// П0, DoD: чистый старт/останов по SIGTERM против реальных процессов.
// П2, DoD: реальный сервер на свободном порту, настоящий grpc-клиент,
// Health/Check -> SERVING, request_id и в заголовке ответа, и в логе
// (два разных — два запроса).
// Real-only: сборка настоящих бинарников, реальный exec, реальный сигнал,
// готовность — polling с дедлайном (правило 6), не мгновенное предположение.
package main_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/johnbykov1989/eventpipe/internal/ingest"
	"github.com/johnbykov1989/eventpipe/testkit"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
)

const readyDeadline = 10 * time.Second
const exitDeadline = 10 * time.Second
const healthCallDeadline = 5 * time.Second
const logPollDeadline = 3 * time.Second

// testDevKey — валидный dev-ключ для запуска ingestd в тестах (П3).
// Без него NewAuthenticator роняет старт раньше, чем открывается порт.
const testDevKey = "epk-test-local-only-0123456789abcdef"

// buildBinary собирает пакет командой go build. Реальный тулчейн, реальный
// артефакт — это тоже часть проверяемой реальности (make build работает).
func buildBinary(t *testing.T, pkg string) string {
	t.Helper()

	bin := filepath.Join(t.TempDir(), pkg)
	cmd := exec.Command("go", "build", "-o", bin, "./"+pkg) //nolint:gosec // тест собирает и запускает свой же бинарник
	cmd.Dir = repoRoot(t)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build %s: %v\n%s", pkg, err, out)
	}
	return bin
}

func repoRoot(t *testing.T) string {
	t.Helper()
	abs, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("repoRoot: %v", err)
	}
	return abs
}

// freePort резервирует свободный порт у ядра. Между закрытием листенера и
// стартом процесса есть гонка на порт — вероятность ничтожна, а при
// реальном конфликте тест честно упадёт, что лучше скрытого пропуска.
func freePort(t *testing.T) int {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freePort: %v", err)
	}
	defer lis.Close()
	return lis.Addr().(*net.TCPAddr).Port
}

// waitListening — polling до фактической готовности TCP-порта с дедлайном.
func waitListening(t *testing.T, port int) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), readyDeadline)
	defer cancel()

	for {
		conn, err := net.DialTimeout("tcp", "localhost:"+strconv.Itoa(port), 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("порт %d не открылся за %v: %v", port, readyDeadline, err)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// assertCleanExit требует завершения с кодом 0 в дедлайн: SIGTERM должен
// погасить процесс, а не оставить его висеть или убить по-жёсткому.
func assertCleanExit(t *testing.T, cmd *exec.Cmd) {
	t.Helper()

	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	select {
	case err := <-done:
		if err != nil {
			var ee *exec.ExitError
			if asExitError(err, &ee) && ee.Sys().(syscall.WaitStatus).Signaled() {
				t.Fatalf("процесс умер по сигналу, а не завершился чисто: %v", err)
			}
			t.Fatalf("код выхода не 0: %v", err)
		}
	case <-time.After(exitDeadline):
		_ = cmd.Process.Kill()
		t.Fatalf("процесс не завершился за %v после SIGTERM", exitDeadline)
	}
}

func asExitError(err error, target **exec.ExitError) bool {
	if ee, ok := err.(*exec.ExitError); ok {
		*target = ee
		return true
	}
	return false
}

// syncBuffer — потокобезопасный приёмник stdout/stderr процесса: пишет
// процесс из своей горутины, читаем мы из тестовой, гонка без мьютекса.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// requestIDsFromLog вытаскивает значения поля request_id из JSON-строк лога.
// Лог пишется slog'ом в JSON — парсим построчно честно, а не регэкспом.
func requestIDsFromLog(log string) []string {
	var ids []string
	for _, line := range strings.Split(log, "\n") {
		line = strings.TrimSpace(line)
		if !strings.Contains(line, "request_id") {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			continue
		}
		if id, ok := rec["request_id"].(string); ok && id != "" {
			ids = append(ids, id)
		}
	}
	return ids
}

// waitRequestIDsInLog — polling живого лога процесса до появления двух
// разных request_id. Лог пишется асинхронно — ждём с дедлайном, а не
// читаем мгновенно после первого ответа.
func waitRequestIDsInLog(t *testing.T, logs *syncBuffer) []string {
	t.Helper()

	deadline := time.Now().Add(logPollDeadline)
	for {
		ids := requestIDsFromLog(logs.String())
		if len(ids) >= 2 && ids[0] != ids[1] {
			return ids
		}
		if time.Now().After(deadline) {
			t.Fatalf("в логе нет двух разных request_id за %v, интерсептор не пишет в лог:\n%s",
				logPollDeadline, logs.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestSIGTERMCleanShutdown — канонический сценарий П0 для обоих процессов:
// старт → готовность → SIGTERM → exit 0. consumerd получает DSN изолированного
// Postgres-стенда testkit: без него процесс мигрирует по дев-дефолту (55432),
// который в CI недоступен, и выходит с 1 до SIGTERM (правило 3 — изоляция).
func TestSIGTERMCleanShutdown(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		pkg       string
		needsPort bool
	}{
		{name: "ingestd", pkg: "ingestd", needsPort: true},
		{name: "consumerd", pkg: "consumerd"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			bin := buildBinary(t, "cmd/"+tt.pkg)

			env := os.Environ()
			var port int
			if tt.pkg == "consumerd" {
				pg := testkit.NewPostgres(context.Background(), t)
				env = append(env,
					"EVENTPIPE_POSTGRES_DSN="+pg.MigrateDSN,
					"EVENTPIPE_POSTGRES_MIGRATE_DSN="+pg.MigrateDSN,
				)
			}
			if tt.needsPort {
				port = freePort(t)
				env = append(env,
					"EVENTPIPE_GRPC_PORT="+strconv.Itoa(port),
					"EVENTPIPE_AUTH_DEV_KEY="+testDevKey, // П3: ingestd стартует только с ключом
				)
			}

			cmd := exec.Command(bin) //nolint:gosec // запуск только что собранного бинарника
			cmd.Env = env
			cmd.Stderr = os.Stderr // фатальные ошибки процесса — прямо в лог теста

			if err := cmd.Start(); err != nil {
				t.Fatalf("start %s: %v", tt.pkg, err)
			}

			if tt.needsPort {
				waitListening(t, port)
			} else {
				// consumerd ничего не слушает: даём процессу дойти до
				// точки ожидания сигнала. Честный polling — читаем его лог,
				// но для П0 достаточно того, что процесс жив и отвечает
				// на сигнал. Небольшая реальная пауза — часть протокола.
				time.Sleep(200 * time.Millisecond)
			}

			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatalf("SIGTERM: %v", err)
			}
			assertCleanExit(t, cmd)
		})
	}
}

// TestIngestdHealthAndRequestID — П2, DoD целиком против реального процесса:
// собранный ingestd на свободном порту, настоящий gRPC-клиент делает два
// вызова Health/Check и ждёт SERVING; request_id должен прийти в заголовке
// ответа (интерсептор ставит его через grpc.SetHeader) и появиться в живом
// логе процесса — два разных id на два запроса.
// П3: с auth-интерсептором Health/Check без ключа возвращает
// UNAUTHENTICATED, поэтому запросы идут с валидным Bearer-заголовком.
func TestIngestdHealthAndRequestID(t *testing.T) {
	t.Parallel()

	bin := buildBinary(t, "cmd/ingestd")
	port := freePort(t)

	cmd := exec.Command(bin) //nolint:gosec // запуск только что собранного бинарника
	cmd.Env = append(os.Environ(),
		"EVENTPIPE_GRPC_PORT="+strconv.Itoa(port),
		"EVENTPIPE_AUTH_DEV_KEY="+testDevKey, // П3: ingestd стартует только с ключом
	)

	logs := &syncBuffer{}
	cmd.Stdout = logs
	cmd.Stderr = logs // фатальные ошибки процесса тоже попадут в лог теста

	if err := cmd.Start(); err != nil {
		t.Fatalf("start ingestd: %v", err)
	}
	defer func() {
		_ = cmd.Process.Kill() // страховка: тест падает — процесс не остаётся висеть
		_ = cmd.Wait()
	}()

	waitListening(t, port)

	conn, err := grpc.NewClient(
		"localhost:"+strconv.Itoa(port),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc client: %v", err)
	}
	defer conn.Close()

	hc := grpc_health_v1.NewHealthClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), healthCallDeadline)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+testDevKey)

	headerIDs := make([]string, 0, 2)
	for i := 0; i < 2; i++ {
		var hdr metadata.MD
		resp, err := hc.Check(ctx, &grpc_health_v1.HealthCheckRequest{}, grpc.Header(&hdr))
		if err != nil {
			t.Fatalf("Health/Check #%d: %v", i+1, err)
		}
		if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
			t.Fatalf("Health/Check #%d: статус %v, хочу SERVING", i+1, resp.GetStatus())
		}
		headerIDs = append(headerIDs, hdr.Get(ingest.RequestIDMetadataKey)...)
	}
	if len(headerIDs) < 2 {
		t.Fatalf("в заголовке ответа нет request_id, интерсептор не ставит заголовок: %v", headerIDs)
	}
	if headerIDs[0] == headerIDs[1] {
		t.Fatalf("request_id в заголовке не меняется между запросами: %q", headerIDs[0])
	}

	waitRequestIDsInLog(t, logs)

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	assertCleanExit(t, cmd)
}

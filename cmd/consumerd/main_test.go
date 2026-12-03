// main_test.go — consumerd против реального процесса.
//
// П0 (DoD): чистый старт/останов по SIGTERM — real-only: сборка настоящего
// бинарника, реальный exec, реальный сигнал; готовность — polling по
// фактическому выводу процесса (правило 6), не фиксированная пауза.
//
// П14 (DoD): consumerd как процесс потребляет события из реального Kafka
// и пишет их в изолированную схему Postgres: 10 событий → polling в БД
// с дедлайном → чистый SIGTERM. Изоляция через EVENTPIPE_* (правило 3):
// свой топик, своя группа, своя схема — тест не зависит от дев-конфига.
package main_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/johnbykov1989/eventpipe/testkit"
)

const (
	readyDeadline = 10 * time.Second
	exitDeadline  = 10 * time.Second

	// deliveryDeadline — дедлайн доставки до БД для процессного теста:
	// включает старт процесса, миграции и подключение группы — шире, чем
	// 2s в e2e-тесте, где всё уже поднято.
	deliveryDeadline = 30 * time.Second
	pollStep         = 50 * time.Millisecond
	batchSize        = 10

	// sourceType — source тестовых событий (инвариант ingestd: source =
	// тип события, он же ключ партиции).
	sourceType = "consd.test"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	abs, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("repoRoot: %v", err)
	}
	return abs
}

func buildBinary(t *testing.T, pkg string) string {
	t.Helper()

	bin := filepath.Join(t.TempDir(), "bin")
	cmd := exec.Command("go", "build", "-o", bin, "./"+pkg) //nolint:gosec // тест собирает и запускает свой же бинарник
	cmd.Dir = repoRoot(t)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build %s: %v\n%s", pkg, err, out)
	}
	return bin
}

// procLog — живой сбор логов процесса: строки копятся, стартовая строка
// сигнализируется каналом. Один читатель на трубу (конкурирующих чтений
// из os.File нет).
type procLog struct {
	mu    sync.Mutex
	lines []string
	start chan struct{}
}

// captureLog запускает горутину-читатель stdout+stderr процесса.
func captureLog(pr *os.File) *procLog {
	pl := &procLog{start: make(chan struct{}, 1)}
	go func() {
		sc := bufio.NewScanner(pr)
		sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		for sc.Scan() {
			line := sc.Text()
			pl.mu.Lock()
			pl.lines = append(pl.lines, line)
			pl.mu.Unlock()
			if strings.Contains(line, "consumerd: старт") {
				select {
				case pl.start <- struct{}{}:
				default:
				}
			}
		}
	}()
	return pl
}

// waitStarted — polling стартовой строки с дедлайном (правило 6): если
// процесс до неё не дошёл или умер — падаем по дедлайну, не молчим.
func (pl *procLog) waitStarted(t *testing.T) {
	t.Helper()
	select {
	case <-pl.start:
		return
	case <-time.After(readyDeadline):
		pl.dump(t, "стартовая строка не появилась")
		t.Fatalf("стартовая строка не появилась в логе за %v", readyDeadline)
	}
}

// dump печатает хвост лога процесса — для диагностики падений.
func (pl *procLog) dump(t *testing.T, why string) {
	t.Helper()
	pl.mu.Lock()
	defer pl.mu.Unlock()
	const tail = 30
	first := len(pl.lines) - tail
	if first < 0 {
		first = 0
	}
	t.Logf("лог процесса (%s), последние строки:", why)
	for _, l := range pl.lines[first:] {
		t.Logf("  %s", l)
	}
	if len(pl.lines) == 0 {
		t.Logf("  (лог пуст)")
	}
}

// assertCleanExit требует завершения с кодом 0 в дедлайн: SIGTERM должен
// погасить процесс чисто, а не оставить его висеть или убить по сигналу.
func assertCleanExit(t *testing.T, cmd *exec.Cmd, pl *procLog) {
	t.Helper()

	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	select {
	case err := <-done:
		if err == nil {
			return
		}
		var ee *exec.ExitError
		if ok := asExitError(err, &ee); ok && ee.Sys().(syscall.WaitStatus).Signaled() {
			t.Fatalf("процесс умер по сигналу, а не завершился чисто: %v", err)
		}
		pl.dump(t, "код выхода не 0")
		t.Fatalf("код выхода не 0: %v", err)
	case <-time.After(exitDeadline):
		_ = cmd.Process.Kill()
		pl.dump(t, "не завершился после SIGTERM")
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

// processAlive — сигналом 0 проверяем, что процесс ещё жив (не упал
// молча между waitStarted и polling).
func processAlive(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	if err := cmd.Process.Signal(syscall.Signal(0)); err != nil {
		t.Fatalf("процесс умер до polling: %v", err)
	}
}

// brokersFor — брокеры: TEST_KAFKA_BROKERS, fallback дев-стенда.
func brokersFor(t *testing.T) []string {
	t.Helper()
	if env := os.Getenv("TEST_KAFKA_BROKERS"); env != "" {
		return strings.Split(env, ",")
	}
	return []string{"localhost:9092"}
}

// encodeRecord — проводная запись (формат produce.eventsJSON).
func encodeRecord(t *testing.T, id string) []byte {
	t.Helper()
	b, err := json.Marshal(struct {
		ID      string          `json:"id"`
		Type    string          `json:"type"`
		Payload json.RawMessage `json:"payload"`
	}{
		ID:      id,
		Type:    sourceType,
		Payload: json.RawMessage(`{}`),
	})
	require.NoError(t, err)
	return b
}

// publishRecords публикует n событий реальным продюсером kgo (source —
// ключ партиции, как в produce.Publish). id = consd-<run>-NN — тот же
// префикс, по которому polling ищет в БД.
func publishRecords(t *testing.T, brokers []string, topic string, run int64, n int) {
	t.Helper()
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("consd-%d-%02d", run, i)
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(t, err)
	defer cl.Close()
	recs := make([]*kgo.Record, n)
	for i, id := range ids {
		recs[i] = &kgo.Record{Topic: topic, Key: []byte(sourceType), Value: encodeRecord(t, id)}
	}
	require.NoError(t, cl.ProduceSync(context.Background(), recs...).FirstErr())
}

// startProcess — собирает и запускает бинарник с env и захватом логов.
func startProcess(t *testing.T, env []string) (*exec.Cmd, *os.File, *procLog) {
	t.Helper()

	bin := buildBinary(t, "cmd/consumerd")
	cmd := exec.Command(bin) //nolint:gosec // запуск только что собранного бинарника
	cmd.Env = append(os.Environ(), env...)

	// os.Pipe(), а не cmd.StdoutPipe(): StdoutPipe закрывает читатель при
	// первом Wait, а нам нужно читать ДО Wait.
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	cmd.Stdout = pw
	cmd.Stderr = pw

	if err := cmd.Start(); err != nil {
		t.Fatalf("start consumerd: %v", err)
	}
	pl := captureLog(pr)
	return cmd, pw, pl
}

// TestSIGTERMCleanShutdown — канонический сценарий П0 для consumerd:
// старт → стартовая строка в логе → SIGTERM → exit 0. Изоляция (правило 3):
// процессу передаётся DSN изолированного Postgres-стенда testkit — без
// него процесс мигрирует по дев-дефолту (55432), который в CI недоступен,
// и падает с exit 1 до SIGTERM.
func TestSIGTERMCleanShutdown(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	pg := testkit.NewPostgres(ctx, t)

	env := []string{
		"EVENTPIPE_POSTGRES_DSN=" + pg.MigrateDSN,
		"EVENTPIPE_POSTGRES_MIGRATE_DSN=" + pg.MigrateDSN,
	}

	cmd, pw, pl := startProcess(t, env)

	pl.waitStarted(t)

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	assertCleanExit(t, cmd, pl)

	_ = pw.Close()
}

// TestConsumerd_ConsumeToPostgres — П14: consumerd как реальный процесс
// потребляет события из реального Kafka и пишет их в изолированную схему
// Postgres. Изоляция через EVENTPIPE_*: свой топик, своя группа, своя
// схема (run ID testkit). Миграции процесс выполняет сам — в тесте схема
// только создаётся; polling терпит «таблицы ещё нет» до дедлайна.
func TestConsumerd_ConsumeToPostgres(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	bs := brokersFor(t)
	run := time.Now().UnixNano()
	topic := fmt.Sprintf("events-consd-%d", run)
	group := fmt.Sprintf("g-consd-%d", run)
	testkit.CreateTopic(ctx, t, bs, topic, 1)

	pg := testkit.NewPostgres(ctx, t)

	// pg.MigrateDSN — postgres:// с options search_path: годится и пулу
	// (pgx понимает options как runtime-параметр), и миграциям (store
	// конвертирует postgres:// → pgx5:// с сохранением параметров).
	// Оба DSN указываем явно: дефолтный MigrateDSN без search_path уронил
	// бы миграции в public, а пул ищет таблицу в изолированной схеме.
	env := []string{
		"EVENTPIPE_KAFKA_BROKERS=" + strings.Join(bs, ","),
		"EVENTPIPE_KAFKA_TOPIC=" + topic,
		"EVENTPIPE_KAFKA_GROUP_ID=" + group,
		"EVENTPIPE_POSTGRES_DSN=" + pg.MigrateDSN,
		"EVENTPIPE_POSTGRES_MIGRATE_DSN=" + pg.MigrateDSN,
	}
	cmd, pw, pl := startProcess(t, env)

	pl.waitStarted(t)

	publishRecords(t, bs, topic, run, batchSize)

	// Polling в БД с дедлайном. Ошибка запроса до готовности схемы
	// (процесс мигрирует сам) — не фатальна: повторяем до дедлайна.
	start := time.Now()
	got := 0
	for {
		qerr := pg.Pool.QueryRow(ctx,
			"SELECT count(*) FROM events WHERE id LIKE $1",
			fmt.Sprintf("consd-%d-%%", run)).Scan(&got)
		if qerr == nil && got == batchSize {
			break
		}
		if time.Since(start) >= deliveryDeadline {
			pl.dump(t, "события не дошли")
			if qerr != nil {
				t.Fatalf("за %v запрос к events не заработал: %v", deliveryDeadline, qerr)
			}
			t.Fatalf("за %v в БД доехало %d/%d событий", deliveryDeadline, got, batchSize)
		}
		time.Sleep(pollStep)
	}
	t.Logf("доставлено %d/%d за %v", got, batchSize, time.Since(start))

	processAlive(t, cmd)

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	assertCleanExit(t, cmd, pl)
	_ = pw.Close()
}

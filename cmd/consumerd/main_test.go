// П0, DoD: чистый старт/останов consumerd по SIGTERM против реального процесса.
// Real-only: сборка настоящего бинарника, реальный exec, реальный сигнал.
// Готовность — polling по фактическому выводу процесса (правило 6),
// не фиксированная пауза и не предположения.
package main_test

import (
	"bufio"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

const readyDeadline = 10 * time.Second
const exitDeadline = 10 * time.Second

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
	cmd := exec.Command("go", "build", "-o", bin, "./"+pkg) //nolint:gosec // тест собирает и запускает свой же бинарник //nolint:gosec // тест собирает и запускает свой же бинарник
	cmd.Dir = repoRoot(t)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build %s: %v\n%s", pkg, err, out)
	}
	return bin
}

// waitStarted читает stdout процесса в реальном времени и ждёт стартовую
// строку лога — polling с дедлайном (правило 6). Процесс genuinely пишет
// "consumerd: старт" через slog; если он до этой точки не дошёл, тест
// падает по дедлайну, а не проходит молча.
func waitStarted(t *testing.T, out *os.File) {
	t.Helper()

	stdout, err := os.Open(out.Name())
	_ = stdout
	_ = err

	r := bufio.NewReader(out)
	lines := make(chan string, 16)

	go func() {
		for {
			line, err := r.ReadString('\n')
			if line != "" {
				lines <- line
			}
			if err != nil {
				close(lines)
				return
			}
		}
	}()

	ctx := time.After(readyDeadline)
	for {
		select {
		case <-ctx:
			t.Fatalf("стартовая строка не появилась в логе за %v", readyDeadline)
		case line, ok := <-lines:
			if !ok {
				t.Fatal("stdout закрылся раньше стартовой строки — процесс умер")
			}
			if strings.Contains(line, "consumerd: старт") {
				return
			}
		}
	}
}

// assertCleanExit требует завершения с кодом 0 в дедлайн: SIGTERM должен
// погасить процесс чисто, а не оставить его висеть или убить по сигналу.
func assertCleanExit(t *testing.T, cmd *exec.Cmd) {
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
		t.Fatalf("код выхода не 0: %v", err)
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

// TestSIGTERMCleanShutdown — канонический сценарий П0 для consumerd:
// старт → стартовая строка в логе → SIGTERM → exit 0.
func TestSIGTERMCleanShutdown(t *testing.T) {
	t.Parallel()

	bin := buildBinary(t, "cmd/consumerd")

	cmd := exec.Command(bin) //nolint:gosec // запуск только что собранного бинарника
	cmd.Env = os.Environ()

	// Трубу создаём os.Pipe(), а не cmd.StdoutPipe(): StdoutPipe закрывает
	// читатель при первом Wait, а нам нужно читать ДО Wait.
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	cmd.Stdout = pw
	cmd.Stderr = pw // фатальные ошибки процесса — в тот же поток

	if err := cmd.Start(); err != nil {
		t.Fatalf("start consumerd: %v", err)
	}

	waitStarted(t, pr)

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	assertCleanExit(t, cmd)

	_ = pw.Close()
}

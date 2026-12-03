// П8: тесты сборки наблюдаемости. Ручки проверяются по HTTP, как их
// увидят скрейпер Prometheus и probe; shutdown — по отмене контекста
// (правило 9); конфликт порта — fail-fast вместо тихой деградации.
package obs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/johnbykov1989/eventpipe/internal/obs/health"
	"github.com/johnbykov1989/eventpipe/internal/obs/metrics"
)

// staticChecker — чекер с заранее заданным результатом ping.
type staticChecker struct{ err error }

func (s staticChecker) Ping(context.Context) error { return s.err }

// freePort — свободный порт на момент проверки. Слушатель закрывается
// сразу: между close и повторным bind порт теоретически может занять
// кто-то другой, но на практике окно микросекунды, а детерминировать
// ephemeral-порт иначе нельзя: Addr ":0" не сообщает выбранный порт.
func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// startServer поднимает Server в горутине и ждёт готовности опросом
// /metrics: Bind-окно маленькое, но без ожидания первый HTTP-запрос
// может прийти в ListenAndServe раньше, чем он начал слушать.
// Возвращаемое значение никому не нужно (тесты работают через HTTP),
// поэтому функция ничего не возвращает — unparam чист.
func startServer(t *testing.T, port int, c *metrics.IngestedCounter, h *health.Handler) {
	t.Helper()
	srv := NewServer(port, c, h)
	go func() { _ = srv.Run(context.Background()) }()

	require.Eventually(t, func() bool {
		resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", port))
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 3*time.Second, 20*time.Millisecond, "сервер не поднялся на порту %d", port)
}

// TestNewServer_ServesBothEndpoints — обе ручки живы и отдают ожидаемое:
// /metrics — exposition-формат со счётчиком, /healthz — 200 у живой
// зависимости. Неизвестный путь — 404: наружу торчит только нужное.
func TestNewServer_ServesBothEndpoints(t *testing.T) {
	port := freePort(t)
	c := metrics.NewIngested()
	c.IncOK()
	c.IncErr()

	startServer(t, port, c, health.NewHandler(staticChecker{}, time.Second))
	base := fmt.Sprintf("http://127.0.0.1:%d", port)

	resp, err := http.Get(base + "/metrics")
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Contains(t, string(body), `ep_ingested_total{status="ok"} 1`)
	require.Contains(t, string(body), `ep_ingested_total{status="err"} 1`)

	resp2, err := http.Get(base + "/healthz")
	require.NoError(t, err)
	defer resp2.Body.Close()
	require.Equal(t, http.StatusOK, resp2.StatusCode)

	resp3, err := http.Get(base + "/unknown")
	require.NoError(t, err)
	defer resp3.Body.Close()
	require.Equal(t, http.StatusNotFound, resp3.StatusCode)
}

// TestNewServer_HealthzDegraded — health-ручка в сборке прокидывает
// деградацию зависимости наружу: 503 доходит до скрейпера/probe.
func TestNewServer_HealthzDegraded(t *testing.T) {
	port := freePort(t)
	startServer(t, port, metrics.NewIngested(),
		health.NewHandler(staticChecker{errors.New("broker down")}, time.Second))

	resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/healthz", port))
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
}

// TestRun_GracefulShutdown — отмена контекста: Run завершается сам,
// с дедлайном Shutdown, и не возвращает ошибку: ErrServerClosed —
// штатное завершение, а не сбой.
func TestRun_GracefulShutdown(t *testing.T) {
	port := freePort(t)
	srv := NewServer(port, metrics.NewIngested(),
		health.NewHandler(staticChecker{}, time.Second))

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Run(ctx) }()

	// Ждём готовности через сам порт, без HTTP: shutdown-тесту
	// достаточно факта, что слушатель начал принимать соединения.
	require.Eventually(t, func() bool {
		conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 100*time.Millisecond)
		if err != nil {
			return false
		}
		_ = conn.Close()
		return true
	}, 3*time.Second, 20*time.Millisecond)

	cancel()
	select {
	case err := <-errCh:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Run не завершился после отмены контекста")
	}
}

// TestRun_PortConflict — занятый порт: Run возвращает ошибку listening
// вместо зависания или паники. fail-fast на старте — тот же принцип,
// что у auth и продюсера в main.go.
func TestRun_PortConflict(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	port := l.Addr().(*net.TCPAddr).Port

	srv := NewServer(port, metrics.NewIngested(),
		health.NewHandler(staticChecker{}, time.Second))
	err = srv.Run(context.Background())
	require.Error(t, err)
}

// П8: тесты счётчика ep_ingested_total. Правило 9: конкурентный инкремент
// проверяется гонкой горутин — go test -race ловит атомарность без мьютекса.
package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestNewIngested_Zero фиксирует стартовое состояние: счётчик с нуля,
// а не с единицы — Prometheus-семантика counter (первое событие = 1).
func TestNewIngested_Zero(t *testing.T) {
	c := NewIngested()
	ok, err := c.Snapshot()
	require.Zero(t, ok)
	require.Zero(t, err)
}

// TestStatusConstants — значения label'ов не меняются молча: скрейпер
// и дашборды в Grafana завязаны на строки "ok" и "err".
func TestStatusConstants(t *testing.T) {
	require.Equal(t, "ok", StatusOK)
	require.Equal(t, "err", StatusErr)
}

// TestIncOK_IncErr_Snapshot — базовая арифметика инкрементов по статусам.
func TestIncOK_IncErr_Snapshot(t *testing.T) {
	c := NewIngested()
	c.IncOK()
	c.IncOK()
	c.IncOK()
	c.IncErr()

	ok, err := c.Snapshot()
	require.Equal(t, int64(3), ok)
	require.Equal(t, int64(1), err)

	// Snapshot не модифицирует счётчик: повторный вызов — те же значения.
	ok2, err2 := c.Snapshot()
	require.Equal(t, ok, ok2)
	require.Equal(t, err, err2)
}

// TestWritePrometheus_Format — экспорт в exposition-формате: HELP, TYPE
// и строки с label'ами. %q даёт статус в двойных кавычках — так скрейпер
// Prometheus распознаёт сериализацию label.
func TestWritePrometheus_Format(t *testing.T) {
	c := NewIngested()
	c.IncOK()
	c.IncErr()
	c.IncErr()

	var b strings.Builder
	c.WritePrometheus(&b)
	out := b.String()

	require.Contains(t, out, "# HELP ep_ingested_total ")
	require.Contains(t, out, "# TYPE ep_ingested_total counter")
	require.Contains(t, out, `ep_ingested_total{status="ok"} 1`)
	require.Contains(t, out, `ep_ingested_total{status="err"} 2`)
	// Строки разделены переводами строк — иначе скрейпер склеит записи.
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		require.NotEmpty(t, line)
	}
}

// TestWritePrometheus_EmptyCounter — пустой счётчик экспортирует нули:
// скрейпер должен видеть обе серии сразу, а не ждать первого инкремента.
func TestWritePrometheus_EmptyCounter(t *testing.T) {
	var b strings.Builder
	NewIngested().WritePrometheus(&b)
	out := b.String()
	require.Contains(t, out, `ep_ingested_total{status="ok"} 0`)
	require.Contains(t, out, `ep_ingested_total{status="err"} 0`)
}

// TestHandler — HTTP-хендлер: 200, Content-Type exposition-формата,
// тело начинается с HELP-строки и содержит обе серии.
func TestHandler(t *testing.T) {
	c := NewIngested()
	c.IncOK()

	rec := httptest.NewRecorder()
	Handler(c).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Header().Get("Content-Type"), "text/plain")
	body := rec.Body.String()
	require.True(t, strings.HasPrefix(body, "# HELP ep_ingested_total"))
	require.Contains(t, body, `ep_ingested_total{status="ok"} 1`)
	require.Contains(t, body, `ep_ingested_total{status="err"} 0`)
}

// TestConcurrentIncrements — гонка: 100 горутин инкрементируют OK и ERR
// вперемешку. Итог — ровно n+n, атомарность без мьютекса (правило 9).
// Запуск: go test -race ./internal/obs/metrics/
func TestConcurrentIncrements(t *testing.T) {
	c := NewIngested()
	const n = 100
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.IncOK()
			c.IncErr()
		}()
	}
	wg.Wait()
	ok, err := c.Snapshot()
	require.Equal(t, int64(n), ok)
	require.Equal(t, int64(n), err)
}

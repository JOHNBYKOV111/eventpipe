// П8: тесты счётчика ep_ingested_total. Правило 9: конкурентный инкремент
// проверяется гонкой горутин — go test -race ловит атомарность без мьютекса.
// П17: те же проверки для DedupCounter (ep_dedup_total, ep_dedup_failures_total).
package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/johnbykov1989/eventpipe/internal/consume"
)

// Компиляторная гарантия шва: реализация метрик consumerd удовлетворяет
// интерфейсу дедуп-фильтра (правило 2 — расщепление). consume не зависит
// от metrics, цикла нет.
var _ consume.DedupMetrics = (*DedupCounter)(nil)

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

// TestNewDedup_Zero — стартовое состояние DedupCounter: все три значения
// с нуля (Prometheus-семантика counter).
func TestNewDedup_Zero(t *testing.T) {
	acquired, duplicate, failOpen := NewDedup().Snapshot()
	require.Zero(t, acquired)
	require.Zero(t, duplicate)
	require.Zero(t, failOpen)
}

// TestDedupConstants — значения label result у ep_dedup_total не меняются
// молча: дашборды завязаны на строки.
func TestDedupConstants(t *testing.T) {
	require.Equal(t, "acquired", DedupResultAcquired)
	require.Equal(t, "duplicate", DedupResultDuplicate)
}

// TestDedupCounter_Arithmetic — арифметика трёх веток дедуп-фильтра.
func TestDedupCounter_Arithmetic(t *testing.T) {
	c := NewDedup()
	c.IncAcquired()
	c.IncAcquired()
	c.IncDuplicate()
	c.IncFailOpen()
	c.IncFailOpen()
	c.IncFailOpen()

	acquired, duplicate, failOpen := c.Snapshot()
	require.Equal(t, int64(2), acquired)
	require.Equal(t, int64(1), duplicate)
	require.Equal(t, int64(3), failOpen)
}

// TestDedupCounter_WritePrometheus_Format — экспорт: два result-серия
// ep_dedup_total и отдельный счётчик деградации ep_dedup_failures_total;
// пустой счётчик отдаёт нули во всех сериях сразу.
func TestDedupCounter_WritePrometheus_Format(t *testing.T) {
	c := NewDedup()
	c.IncAcquired()
	c.IncDuplicate()
	c.IncFailOpen()
	c.IncFailOpen()

	var b strings.Builder
	c.WritePrometheus(&b)
	out := b.String()

	require.Contains(t, out, "# HELP ep_dedup_total ")
	require.Contains(t, out, "# TYPE ep_dedup_total counter")
	require.Contains(t, out, `ep_dedup_total{result="acquired"} 1`)
	require.Contains(t, out, `ep_dedup_total{result="duplicate"} 1`)
	require.Contains(t, out, "# HELP ep_dedup_failures_total ")
	require.Contains(t, out, "# TYPE ep_dedup_failures_total counter")
	require.Contains(t, out, `ep_dedup_failures_total 2`)
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		require.NotEmpty(t, line)
	}

	var bEmpty strings.Builder
	NewDedup().WritePrometheus(&bEmpty)
	require.Contains(t, bEmpty.String(), `ep_dedup_total{result="acquired"} 0`)
	require.Contains(t, bEmpty.String(), `ep_dedup_total{result="duplicate"} 0`)
	require.Contains(t, bEmpty.String(), `ep_dedup_failures_total 0`)
}

// TestDedupCounter_ConcurrentIncrements — гонка: 100 горутин инкрементируют
// все три ветки вперемешку; итог — ровно n по каждой. Атомарность без
// мьютекса (правило 9).
func TestDedupCounter_ConcurrentIncrements(t *testing.T) {
	c := NewDedup()
	const n = 100
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.IncAcquired()
			c.IncDuplicate()
			c.IncFailOpen()
		}()
	}
	wg.Wait()
	acquired, duplicate, failOpen := c.Snapshot()
	require.Equal(t, int64(n), acquired)
	require.Equal(t, int64(n), duplicate)
	require.Equal(t, int64(n), failOpen)
}

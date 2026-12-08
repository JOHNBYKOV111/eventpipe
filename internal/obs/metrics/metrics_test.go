// П8: тесты счётчика ep_ingested_total. Правило 9: конкурентный инкремент
// проверяется гонкой горутин — go test -race ловит атомарность без мьютекса.
// П17: те же проверки для DedupCounter (ep_dedup_total, ep_dedup_failures_total).
// П24: PublishLatency, DLQCounter, LagGauge, StoreBatchSize, Aggregate.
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

// ─── П24: новые метрики ───────────────────────────────────────────────

// TestMetricNameConstants — имена серий lag-метрик: контракт дашбордов.
func TestMetricNameConstants(t *testing.T) {
	require.Equal(t, "ep_consumer_lag", MetricConsumerLag)
	require.Equal(t, "ep_dlq_lag", MetricDlqLag)
}

// TestPublishLatency_Empty — пустая гистограмма: нули во всех бакетах,
// _sum 0 и _count 0 в экспорте. Скрейпер видит все серии сразу.
func TestPublishLatency_Empty(t *testing.T) {
	h := NewPublishLatency()
	counts, sum, count := h.Snapshot()
	require.Len(t, counts, 12)
	for _, c := range counts {
		require.Zero(t, c)
	}
	require.Zero(t, sum)
	require.Zero(t, count)

	var b strings.Builder
	h.WritePrometheus(&b)
	out := b.String()
	require.Contains(t, out, "# HELP ep_publish_latency_seconds ")
	require.Contains(t, out, "# TYPE ep_publish_latency_seconds histogram")
	require.Contains(t, out, `ep_publish_latency_seconds_bucket{le="0.001"} 0`)
	require.Contains(t, out, `ep_publish_latency_seconds_bucket{le="+Inf"} 0`)
	require.Contains(t, out, "ep_publish_latency_seconds_sum 0")
	require.Contains(t, out, "ep_publish_latency_seconds_count 0")
}

// TestPublishLatency_Observe_Cumulative — семантика cumulative-бакетов
// exposition: наблюдение ≤ верхней границы заходит во ВСЕ большие бакеты.
// Наблюдения: 0.001, 0.02, 0.5, 15 (последнее — только в +Inf).
// Ожидаемые cumulative-счётчики: [1,1,1,2,2,2,2,3,3,3,3,3].
func TestPublishLatency_Observe_Cumulative(t *testing.T) {
	h := NewPublishLatency()
	h.Observe(0.001)
	h.Observe(0.02)
	h.Observe(0.5)
	h.Observe(15)

	counts, sum, count := h.Snapshot()
	require.Equal(t, []int64{1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 3}, counts)
	require.InDelta(t, 15.521, sum, 1e-6) // 0.001+0.02+0.5+15
	require.Equal(t, int64(4), count)
}

// TestPublishLatency_NegativeIgnored — отрицательное время: часы не дают
// назад; наблюдение не должно портить гистограмму (fail-closed на входе).
func TestPublishLatency_NegativeIgnored(t *testing.T) {
	h := NewPublishLatency()
	h.Observe(-1)
	_, sum, count := h.Snapshot()
	require.Zero(t, sum)
	require.Zero(t, count)
}

// TestPublishLatency_Concurrent — гонка: 100 горутин наблюдают значение
// 0.001; оно ≤ le во всех бакетах, поэтому каждый бакет = count = n.
func TestPublishLatency_Concurrent(t *testing.T) {
	h := NewPublishLatency()
	const n = 100
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h.Observe(0.001)
		}()
	}
	wg.Wait()
	counts, _, count := h.Snapshot()
	require.Equal(t, int64(n), count)
	for _, c := range counts {
		require.Equal(t, int64(n), c)
	}
}

// TestDLQCounter — арифметика и экспорт ep_dlq_total: счётчик успешных
// публикаций в DLQ, растёт всегда, не убывает; пустой отдаёт 0.
func TestDLQCounter(t *testing.T) {
	c := NewDLQ()
	require.Zero(t, c.Snapshot())

	c.Inc()
	c.Inc()
	c.Inc()
	require.Equal(t, int64(3), c.Snapshot())

	var b strings.Builder
	c.WritePrometheus(&b)
	out := b.String()
	require.Contains(t, out, "# HELP ep_dlq_total ")
	require.Contains(t, out, "# TYPE ep_dlq_total counter")
	require.Contains(t, out, "ep_dlq_total 3")

	var bEmpty strings.Builder
	NewDLQ().WritePrometheus(&bEmpty)
	require.Contains(t, bEmpty.String(), "ep_dlq_total 0")
}

// TestLagGauge — gauge-семантика: Set выставляет значение целиком
// (опросчик), а не инкрементирует. Экспорт — TYPE gauge с именем серии.
func TestLagGauge(t *testing.T) {
	consumer := NewLagGauge(MetricConsumerLag)
	dlq := NewLagGauge(MetricDlqLag)
	require.Zero(t, consumer.Snapshot())
	require.Zero(t, dlq.Snapshot())

	consumer.Set(7)
	dlq.Set(1)
	require.Equal(t, int64(7), consumer.Snapshot())
	require.Equal(t, int64(1), dlq.Snapshot())

	var b strings.Builder
	consumer.WritePrometheus(&b)
	out := b.String()
	require.Contains(t, out, "# HELP ep_consumer_lag ")
	require.Contains(t, out, "# TYPE ep_consumer_lag gauge")
	require.Contains(t, out, "ep_consumer_lag 7")

	var bDlq strings.Builder
	dlq.WritePrometheus(&bDlq)
	require.Contains(t, bDlq.String(), "ep_dlq_lag 1")
}

// TestStoreBatchSize_Observe_Cumulative — гистограмма размеров батчей:
// cumulative-бакеты; сумма — сумма размеров; 300 (вне последнего бакета)
// попадает только в +Inf. Наблюдения: 1, 10, 10, 300.
// Ожидаемые cumulative-счётчики: [1,1,2,2,2,2,2], sum 321, count 4.
func TestStoreBatchSize_Observe_Cumulative(t *testing.T) {
	h := NewStoreBatchSize()
	h.Observe(1)
	h.Observe(10)
	h.Observe(10)
	h.Observe(300)

	counts, sum, count := h.Snapshot()
	require.Equal(t, []int64{1, 1, 3, 3, 3, 3, 3}, counts)
	require.Equal(t, int64(321), sum)
	require.Equal(t, int64(4), count)

	var b strings.Builder
	h.WritePrometheus(&b)
	out := b.String()
	require.Contains(t, out, "# HELP ep_store_batch_size ")
	require.Contains(t, out, "# TYPE ep_store_batch_size histogram")
	require.Contains(t, out, `ep_store_batch_size_bucket{le="1"} 1`)
	require.Contains(t, out, `ep_store_batch_size_bucket{le="+Inf"} 4`)
	require.Contains(t, out, "ep_store_batch_size_sum 321")
	require.Contains(t, out, "ep_store_batch_size_count 4")
}

// TestStoreBatchSize_NegativeIgnored — отрицательный размер: fail-closed.
func TestStoreBatchSize_NegativeIgnored(t *testing.T) {
	h := NewStoreBatchSize()
	h.Observe(-1)
	_, sum, count := h.Snapshot()
	require.Zero(t, sum)
	require.Zero(t, count)
}

// TestAggregate — единый /metrics: несколько экспортеров подряд, серии
// не пересекаются; nil-части пропускаются без паники.
func TestAggregate(t *testing.T) {
	ingested := NewIngested()
	ingested.IncOK()
	dedup := NewDedup()
	dedup.IncDuplicate()

	agg := NewAggregate(ingested, nil, dedup)
	var b strings.Builder
	agg.WritePrometheus(&b)
	out := b.String()

	require.Contains(t, out, `ep_ingested_total{status="ok"} 1`)
	require.Contains(t, out, `ep_dedup_total{result="duplicate"} 1`)
	require.NotContains(t, out, "\n\n") // склейка без лишних пустых строк

	// Пустой aggregate — валидный пустой экспорт (не паника).
	var bEmpty strings.Builder
	NewAggregate().WritePrometheus(&bEmpty)
	require.Empty(t, bEmpty.String())
}

// TestHandler_Exporter — Handler принимает любой Exporter: единый /metrics
// (Aggregate) возвращает 200 и обе серии.
func TestHandler_Exporter(t *testing.T) {
	ingested := NewIngested()
	dedup := NewDedup()
	dedup.IncAcquired()
	agg := NewAggregate(ingested, dedup)

	rec := httptest.NewRecorder()
	Handler(agg).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	require.Equal(t, http.StatusOK, rec.Code)
	body := rec.Body.String()
	require.Contains(t, body, `ep_ingested_total{status="ok"} 0`)
	require.Contains(t, body, `ep_dedup_total{result="acquired"} 1`)
}

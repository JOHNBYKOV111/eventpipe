// Package metrics — счётчики Prometheus в памяти (П8, П17, П24).
// Правило 9: счётчики на sync/atomic — без мьютексов и конфигураций.
package metrics

import (
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync/atomic"
)

// Status — допустимые значения label status у ep_ingested_total.
const (
	StatusOK  = "ok"
	StatusErr = "err"
)

// IngestedCounter — ep_ingested_total{status}: число событий, принятых
// ingestd, по итогу публикации. Инкремент — один раз на событие по итогу
// (после ретрай-политики П5), не на каждой попытке.
type IngestedCounter struct {
	ok  atomic.Int64
	err atomic.Int64
}

// NewIngested — счётчик с нулевыми значениями.
func NewIngested() *IngestedCounter { return &IngestedCounter{} }

// IncOK — успешная публикация.
func (c *IngestedCounter) IncOK() { c.ok.Add(1) }

// IncErr — публикация не удалась после всех ретраев.
func (c *IngestedCounter) IncErr() { c.err.Add(1) }

// Snapshot — текущие значения: для тестов и диагностики.
func (c *IngestedCounter) Snapshot() (ok, err int64) {
	return c.ok.Load(), c.err.Load()
}

// WritePrometheus — экспорт в текстовом формате exposition (0.0.4).
// Ошибки записи игнорируются осознанно: w — HTTP-ответ скрейперу, который
// может закрыть соединение; ошибка записи не влияет на содержимое счётчика.
func (c *IngestedCounter) WritePrometheus(w io.Writer) {
	ok, err := c.Snapshot()
	_, _ = fmt.Fprint(w, "# HELP ep_ingested_total Число событий, принятых ingestd, по итогу публикации.\n")
	_, _ = fmt.Fprint(w, "# TYPE ep_ingested_total counter\n")
	_, _ = fmt.Fprintf(w, "ep_ingested_total{status=%q} %d\n", StatusOK, ok)
	_, _ = fmt.Fprintf(w, "ep_ingested_total{status=%q} %d\n", StatusErr, err)
}

// Exporter — всё, что умеет экспортировать себя в exposition-формат.
// Реализуют все типы метрик пакета; Handler и Aggregate работают с
// интерфейсом, а не с конкретным типом (П24: единый /metrics со всеми
// сериями). Замена параметра Handler с *IngestedCounter на интерфейс
// обратно совместима: существующие вызовы компилируются как раньше.
type Exporter interface {
	WritePrometheus(w io.Writer)
}

// Handler — HTTP-хендлер /metrics: отдаёт экспортер скрейперу Prometheus.
func Handler(c Exporter) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		c.WritePrometheus(w)
	})
}

// Aggregate — несколько экспортеров одним /metrics: каждая часть пишет
// свои серии подряд; имена серий не пересекаются (контракт вызывающего —
// одна метрика регистрируется в одном месте, двойной HELP — баг wiring).
// nil-части пропускаются: опциональные метрики в wiring не роняют /metrics.
type Aggregate []Exporter

// NewAggregate — собрать набор серий под единый /metrics.
func NewAggregate(parts ...Exporter) Aggregate {
	out := make(Aggregate, 0, len(parts))
	for _, p := range parts {
		if p == nil {
			continue
		}
		out = append(out, p)
	}
	return out
}

// WritePrometheus — экспорт всех частей подряд. Каждая часть оканчивает
// свой вывод "\n" (контракт WritePrometheus всех типов пакета), поэтому
// склейка валидна для скрейпера без дополнительных разделителей.
func (a Aggregate) WritePrometheus(w io.Writer) {
	for _, p := range a {
		p.WritePrometheus(w)
	}
}

// DedupCounter — счётчики дедуп-фильтра consumerd (П17):
// ep_dedup_total{result=acquired|duplicate} и ep_dedup_failures_total.
// Реализует шов consume.DedupMetrics: consume не знает внутренностей
// метрик, consumerd передаёт сюда указатель (правило 2).
//
// Инкременты — один раз на событие: acquired — ключ захвачен, событие
// идёт в БД; duplicate — отброшено до хранилища; fail_open — Redis был
// недоступен, событие ушло в БД без дедупа (деградация: дубли держит
// уникальный индекс). Рост ep_dedup_failures_total — главный сигнал
// деградации: Redis мёртв, конвейер жив.
//
// П24: метрика ep_dedup_hits_total из плана тождественна
// ep_dedup_total{result=acquired|duplicate} (hits = acquired+duplicate) —
// отдельная серия не заводится, чтобы не дублировать данные в скрейпере.
type DedupCounter struct {
	acquired  atomic.Int64
	duplicate atomic.Int64
	failOpen  atomic.Int64
}

// NewDedup — счётчик с нулевыми значениями.
func NewDedup() *DedupCounter { return &DedupCounter{} }

// IncAcquired — успешный захват ключа (см. consume.DedupMetrics).
func (c *DedupCounter) IncAcquired() { c.acquired.Add(1) }

// IncDuplicate — дубликат отброшен до хранилища.
func (c *DedupCounter) IncDuplicate() { c.duplicate.Add(1) }

// IncFailOpen — Redis недоступен, дедуп пропущен (fail-open).
func (c *DedupCounter) IncFailOpen() { c.failOpen.Add(1) }

// Snapshot — текущие значения: для тестов и диагностики.
func (c *DedupCounter) Snapshot() (acquired, duplicate, failOpen int64) {
	return c.acquired.Load(), c.duplicate.Load(), c.failOpen.Load()
}

// WritePrometheus — экспорт дедуп-счётчиков в формате exposition.
// Ошибки записи игнорируются по той же причине, что и в IngestedCounter.
func (c *DedupCounter) WritePrometheus(w io.Writer) {
	acquired, duplicate, failOpen := c.Snapshot()
	_, _ = fmt.Fprint(w, "# HELP ep_dedup_total Итоги дедуп-фильтра consumerd по событию.\n")
	_, _ = fmt.Fprint(w, "# TYPE ep_dedup_total counter\n")
	_, _ = fmt.Fprintf(w, "ep_dedup_total{result=%q} %d\n", DedupResultAcquired, acquired)
	_, _ = fmt.Fprintf(w, "ep_dedup_total{result=%q} %d\n", DedupResultDuplicate, duplicate)
	_, _ = fmt.Fprint(w, "# HELP ep_dedup_failures_total Деградация: Redis был недоступен, дедуп пропущен (fail-open).\n")
	_, _ = fmt.Fprint(w, "# TYPE ep_dedup_failures_total counter\n")
	_, _ = fmt.Fprintf(w, "ep_dedup_failures_total %d\n", failOpen)
}

// DedupResult* — значения label result у ep_dedup_total.
const (
	DedupResultAcquired  = "acquired"
	DedupResultDuplicate = "duplicate"
)

// publishBuckets — фиксированные бакеты ep_publish_latency_seconds
// (секунды). Диапазон подобран под публикацию acks=all (П4): от
// локального стенда (единицы мс) до деградации с ретраями (секунды).
// Расширение бакетов = смена структуры данных в скрейпере — менять
// осознанно.
var publishBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// PublishLatency — ep_publish_latency_seconds (П24): histogram
// длительности публикации батч-группы в Kafka. Наблюдение — один раз
// на вызов producer.PublishBatch (на группу событий одного type),
// по итогу, включая все внутренние ретраи попытки доставки (П5):
// метрика отвечает «сколько клиент ждал публикации», а не «как быстро
// брокер ответил в удачной попытке».
//
// Гистограмма hand-rolled (правило real-only: без prometheus client-библиотеки
// в путях данных): counts по бакетам (cumulative, как ждёт exposition),
// сумма и счёт наблюдений. Атомики — без мьютекса (правило 9).
type PublishLatency struct {
	counts []atomic.Int64 // по publishBuckets, cumulative
	sum    atomic.Int64   // сумма наблюдений в микросекундах (атомарный float невозможен)
	count  atomic.Int64
}

// NewPublishLatency — гистограмма с нулями во всех бакетах.
func NewPublishLatency() *PublishLatency {
	return &PublishLatency{counts: make([]atomic.Int64, len(publishBuckets))}
}

// Observe — одно наблюдение длительности в секундах. Отрицательное
// значение игнорируется (fail-closed на входе: часы не должны давать
// назад; NaN/Inf до сюда не доходят — time.Since их не создаёт).
func (h *PublishLatency) Observe(seconds float64) {
	if seconds < 0 {
		return
	}
	h.count.Add(1)
	h.sum.Add(int64(seconds * 1e6)) // микросекунды целым числом — без гонок float
	for i, ub := range publishBuckets {
		if seconds <= ub {
			h.counts[i].Add(1)
		}
	}
}

// Snapshot — (бакеты cumulative, сумма секунд, число наблюдений).
// Внутри сумма хранится микросекундами; наружу — секунды (дробная часть
// усекается): точность ниже 1µs несущественна для секундной шкалы.
func (h *PublishLatency) Snapshot() (counts []int64, sumSeconds float64, count int64) {
	counts = make([]int64, len(h.counts))
	for i := range h.counts {
		counts[i] = h.counts[i].Load()
	}
	return counts, float64(h.sum.Load()) / 1e6, h.count.Load()
}

// WritePrometheus — экспорт гистограммы: bucket-серии (cumulative,
// включая +Inf), _sum, _count — ровно как ждёт скрейпер Prometheus.
func (h *PublishLatency) WritePrometheus(w io.Writer) {
	_, _ = fmt.Fprint(w, "# HELP ep_publish_latency_seconds Длительность публикации батч-группы в Kafka (по итогу, включая ретраи).\n")
	_, _ = fmt.Fprint(w, "# TYPE ep_publish_latency_seconds histogram\n")
	for i, ub := range publishBuckets {
		_, _ = fmt.Fprintf(w, "ep_publish_latency_seconds_bucket{le=%q} %d\n", strconv.FormatFloat(ub, 'g', -1, 64), h.counts[i].Load())
	}
	_, _ = fmt.Fprintf(w, "ep_publish_latency_seconds_bucket{le=\"+Inf\"} %d\n", h.count.Load())
	_, _ = fmt.Fprintf(w, "ep_publish_latency_seconds_sum %g\n", float64(h.sum.Load())/1e6)
	_, _ = fmt.Fprintf(w, "ep_publish_latency_seconds_count %d\n", h.count.Load())
}

// DLQCounter — ep_dlq_total (П24): счётчик успешных публикаций в
// events.dlq. Инкремент — один раз на запись по итогу синхронной
// публикации (acks=all в ProduceSync); отказ писателя НЕ инкрементирует —
// запись не ушла в DLQ, она доедет повторно. Растёт всегда, не убывает:
// это счётчик, а не глубина. Реализован в consumerd обёрткой над
// consume.DLQWriter (cmd/consumerd/obs.go) — consume не зависит от
// metrics (правило 2).
type DLQCounter struct {
	total atomic.Int64
}

// NewDLQ — счётчик с нулевым значением.
func NewDLQ() *DLQCounter { return &DLQCounter{} }

// Inc — успешная публикация записи в DLQ.
func (c *DLQCounter) Inc() { c.total.Add(1) }

// Snapshot — текущее значение.
func (c *DLQCounter) Snapshot() int64 { return c.total.Load() }

// WritePrometheus — экспорт.
func (c *DLQCounter) WritePrometheus(w io.Writer) {
	_, _ = fmt.Fprint(w, "# HELP ep_dlq_total Успешные публикации записей в DLQ (events.dlq); растёт всегда, не убывает.\n")
	_, _ = fmt.Fprint(w, "# TYPE ep_dlq_total counter\n")
	_, _ = fmt.Fprintf(w, "ep_dlq_total %d\n", c.total.Load())
}

// Имена серий lag-метрик — фиксированный контракт: дашборды Grafana
// завязаны на строки.
const (
	MetricConsumerLag = "ep_consumer_lag"
	MetricDlqLag      = "ep_dlq_lag"
)

// LagGauge — gauge lag-метрик (П24): ep_consumer_lag и ep_dlq_lag.
// Значение не инкрементируется, а выставляется опросчиком целиком
// (kadm раз в интервал) — gauge семантика «состояние сейчас».
//
// ep_dlq_lag — глубина DLQ-топика сейчас: Σ(high watermark − low
// watermark) по партициям. Осознанная семантика из П24: retention,
// вычистивший старые записи, уменьшает метрику — она отвечает на
// вопрос «сколько не разобранного лежит сейчас», а не «сколько
// накопилось за историю» (долгосрочный аудит — Б7). После ручного
// разбора метрика может уменьшаться — это ожидаемо и НЕ тревога.
type LagGauge struct {
	name  string // имя серии, задаётся конструктором из констант выше
	value atomic.Int64
}

// NewLagGauge — gauge с нулевым значением и именем серии из констант
// MetricConsumerLag / MetricDlqLag.
func NewLagGauge(name string) *LagGauge {
	return &LagGauge{name: name}
}

// Set — выставить значение целиком (опросчик lag).
func (g *LagGauge) Set(v int64) { g.value.Store(v) }

// Snapshot — текущее значение.
func (g *LagGauge) Snapshot() int64 { return g.value.Load() }

// WritePrometheus — экспорт.
func (g *LagGauge) WritePrometheus(w io.Writer) {
	switch g.name {
	case MetricConsumerLag:
		_, _ = fmt.Fprint(w, "# HELP ep_consumer_lag Отставание группы консюмера: Σ(end − committed; нет committed — end − start) по партициям топика.\n")
	case MetricDlqLag:
		_, _ = fmt.Fprint(w, "# HELP ep_dlq_lag Глубина DLQ сейчас: Σ(high watermark − low watermark) по партициям; убывает при разборе и retention — «сколько лежит сейчас».\n")
	default:
		_, _ = fmt.Fprintf(w, "# HELP %s Значение lag.\n", g.name)
	}
	_, _ = fmt.Fprintf(w, "# TYPE %s gauge\n", g.name)
	_, _ = fmt.Fprintf(w, "%s %d\n", g.name, g.value.Load())
}

// StoreBatchSize — ep_store_batch_size (П24): histogram размеров батчей,
// доставленных в хранилище. Наблюдение — один раз на вызов consume.Handler
// (батч одной партиции): обёртка в consumerd (cmd/consumerd/obs.go)
// измеряет len(events) до передачи реальному обработчику — consume не
// зависит от metrics (правило 2). Шкала — события, не секунды.
var storeBatchBuckets = []float64{1, 5, 10, 25, 50, 100, 250}

type StoreBatchSize struct {
	counts []atomic.Int64
	sum    atomic.Int64
	count  atomic.Int64
}

// NewStoreBatchSize — гистограмма с нулями.
func NewStoreBatchSize() *StoreBatchSize {
	return &StoreBatchSize{counts: make([]atomic.Int64, len(storeBatchBuckets))}
}

// Observe — размер одного батча, доставленного в хранилище.
// Отрицательное значение игнорируется (fail-closed на входе).
func (h *StoreBatchSize) Observe(n float64) {
	if n < 0 {
		return
	}
	h.count.Add(1)
	h.sum.Add(int64(n))
	for i, ub := range storeBatchBuckets {
		if n <= ub {
			h.counts[i].Add(1)
		}
	}
}

// Snapshot — (бакеты cumulative, сумма размеров, число батчей).
func (h *StoreBatchSize) Snapshot() (counts []int64, sum, count int64) {
	counts = make([]int64, len(h.counts))
	for i := range h.counts {
		counts[i] = h.counts[i].Load()
	}
	return counts, h.sum.Load(), h.count.Load()
}

// WritePrometheus — экспорт в формате гистограммы.
func (h *StoreBatchSize) WritePrometheus(w io.Writer) {
	_, _ = fmt.Fprint(w, "# HELP ep_store_batch_size Размер батчей, доставленных в хранилище (событий на батч партиции).\n")
	_, _ = fmt.Fprint(w, "# TYPE ep_store_batch_size histogram\n")
	for i, ub := range storeBatchBuckets {
		_, _ = fmt.Fprintf(w, "ep_store_batch_size_bucket{le=%q} %d\n", strconv.FormatFloat(ub, 'g', -1, 64), h.counts[i].Load())
	}
	_, _ = fmt.Fprintf(w, "ep_store_batch_size_bucket{le=\"+Inf\"} %d\n", h.count.Load())
	_, _ = fmt.Fprintf(w, "ep_store_batch_size_sum %d\n", h.sum.Load())
	_, _ = fmt.Fprintf(w, "ep_store_batch_size_count %d\n", h.count.Load())
}

// handlerBuckets — фиксированные бакеты ep_ingest_handler_latency_seconds
// (секунды). Диапазон подобран под цель «p99 ingest ≤ 10 мс»: первый
// бакет 0.001 — целевой диапазон, дальше до секунды — деградация.
// Расширение бакетов = смена структуры данных в скрейпере — менять
// осознанно.
var handlerBuckets = []float64{0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1}

// HandlerLatency — ep_ingest_handler_latency_seconds: histogram времени
// обработки PublishBatch внутри gRPC-хендлера ingestd — от входа в метод
// до возврата, без транспорта и очереди воркеров клиента. Наблюдение —
// один раз на RPC-вызов, по итогу (включая все внутренние этапы:
// валидацию, маппинг, публикацию в продюсер). Клиентскую задержку RPC
// эта метрика НЕ измеряет — для неё есть p99 loadgen.
//
// Гистограмма hand-rolled, как PublishLatency (правило real-only):
// counts по бакетам cumulative, сумма в микросекундах, счёт наблюдений.
// Атомики — без мьютекса (правило 9).
type HandlerLatency struct {
	counts []atomic.Int64 // по handlerBuckets, cumulative
	sum    atomic.Int64   // сумма наблюдений в микросекундах
	count  atomic.Int64
}

// NewHandlerLatency — гистограмма с нулями во всех бакетах.
func NewHandlerLatency() *HandlerLatency {
	return &HandlerLatency{counts: make([]atomic.Int64, len(handlerBuckets))}
}

// Observe — одно наблюдение длительности в секундах. Отрицательное
// значение игнорируется (fail-closed на входе, как в PublishLatency).
func (h *HandlerLatency) Observe(seconds float64) {
	if seconds < 0 {
		return
	}
	h.count.Add(1)
	h.sum.Add(int64(seconds * 1e6))
	for i, ub := range handlerBuckets {
		if seconds <= ub {
			h.counts[i].Add(1)
		}
	}
}

// Snapshot — (бакеты cumulative, сумма секунд, число наблюдений).
func (h *HandlerLatency) Snapshot() (counts []int64, sumSeconds float64, count int64) {
	counts = make([]int64, len(h.counts))
	for i := range h.counts {
		counts[i] = h.counts[i].Load()
	}
	return counts, float64(h.sum.Load()) / 1e6, h.count.Load()
}

// WritePrometheus — экспорт в формате гистограммы exposition.
func (h *HandlerLatency) WritePrometheus(w io.Writer) {
	_, _ = fmt.Fprint(w, "# HELP ep_ingest_handler_latency_seconds Время обработки PublishBatch внутри gRPC-хендлера ingestd (без транспорта).\n")
	_, _ = fmt.Fprint(w, "# TYPE ep_ingest_handler_latency_seconds histogram\n")
	for i, ub := range handlerBuckets {
		_, _ = fmt.Fprintf(w, "ep_ingest_handler_latency_seconds_bucket{le=%q} %d\n", strconv.FormatFloat(ub, 'g', -1, 64), h.counts[i].Load())
	}
	_, _ = fmt.Fprintf(w, "ep_ingest_handler_latency_seconds_bucket{le=\"+Inf\"} %d\n", h.count.Load())
	_, _ = fmt.Fprintf(w, "ep_ingest_handler_latency_seconds_sum %g\n", float64(h.sum.Load())/1e6)
	_, _ = fmt.Fprintf(w, "ep_ingest_handler_latency_seconds_count %d\n", h.count.Load())
}

// e2eBuckets — фиксированные бакеты ep_e2e_seconds (секунды). Цель ТЗ —
// сквозная p99 ≤ 2 с, поэтому бакет 2 внутри шкалы; первые значения
// покрывают локальный стенд, дальние — деградации. Расширение бакетов =
// смена структуры данных в скрейпере — менять осознанно.
var e2eBuckets = []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30}

// E2ELatency — ep_e2e_seconds (П24): histogram сквозной латентности
// от публикации в ingestd до записи в хранилище. Наблюдение — один раз
// на событие, в consumerd после успешного апсерта (store). Источник
// времени — поле события с моментом публикации: тип Timestamp, разница
// корректна при одном хосте (compose), в k8s — сверять часы.
// Гистограмма hand-rolled, как HandlerLatency (правило real-only):
// counts по бакетам cumulative, сумма в микросекундах, счёт наблюдений.
// Атомики — без мьютекса (правило 9).
type E2ELatency struct {
	counts []atomic.Int64 // по e2eBuckets, cumulative
	sum    atomic.Int64   // сумма наблюдений в микросекундах
	count  atomic.Int64
}

// NewE2ELatency — гистограмма с нулями во всех бакетах.
func NewE2ELatency() *E2ELatency {
	return &E2ELatency{counts: make([]atomic.Int64, len(e2eBuckets))}
}

// Observe — одно наблюдение длительности в секундах. Отрицательное
// значение игнорируется (fail-closed на входе, как в PublishLatency).
func (h *E2ELatency) Observe(seconds float64) {
	if seconds < 0 {
		return
	}
	h.count.Add(1)
	h.sum.Add(int64(seconds * 1e6))
	for i, ub := range e2eBuckets {
		if seconds <= ub {
			h.counts[i].Add(1)
		}
	}
}

// Snapshot — (бакеты cumulative, сумма секунд, число наблюдений).
func (h *E2ELatency) Snapshot() (counts []int64, sumSeconds float64, count int64) {
	counts = make([]int64, len(h.counts))
	for i := range h.counts {
		counts[i] = h.counts[i].Load()
	}
	return counts, float64(h.sum.Load()) / 1e6, h.count.Load()
}

// WritePrometheus — экспорт в формате гистограммы exposition.
func (h *E2ELatency) WritePrometheus(w io.Writer) {
	_, _ = fmt.Fprint(w, "# HELP ep_e2e_seconds Сквозная латентность: от публикации в ingestd до записи в хранилище.\n")
	_, _ = fmt.Fprint(w, "# TYPE ep_e2e_seconds histogram\n")
	for i, ub := range e2eBuckets {
		_, _ = fmt.Fprintf(w, "ep_e2e_seconds_bucket{le=%q} %d\n", strconv.FormatFloat(ub, 'g', -1, 64), h.counts[i].Load())
	}
	_, _ = fmt.Fprintf(w, "ep_e2e_seconds_bucket{le=\"+Inf\"} %d\n", h.count.Load())
	_, _ = fmt.Fprintf(w, "ep_e2e_seconds_sum %g\n", float64(h.sum.Load())/1e6)
	_, _ = fmt.Fprintf(w, "ep_e2e_seconds_count %d\n", h.count.Load())
}

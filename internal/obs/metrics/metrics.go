// Package metrics — счётчики Prometheus в памяти (П8, П17).
// Правило 9: счётчики на sync/atomic — без мьютексов и конфигураций.
package metrics

import (
	"fmt"
	"io"
	"net/http"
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

// Handler — HTTP-хендлер /metrics: отдаёт счётчик скрейперу Prometheus.
func Handler(c *IngestedCounter) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		c.WritePrometheus(w)
	})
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

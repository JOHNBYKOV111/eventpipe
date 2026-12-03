// Package metrics — счётчики Prometheus в памяти (П8).
// Правило 9: счётчик на sync/atomic — без мьютексов и конфигураций.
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

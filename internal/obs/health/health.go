// Package health — HTTP-ручка живости с реальным ping зависимостей (П8).
package health

import (
	"context"
	"net/http"
	"time"
)

// Checker — всё, что умеет проверять достижимость зависимости.
// produce.Producer удовлетворяет интерфейсу своим Ping.
type Checker interface {
	Ping(ctx context.Context) error
}

// Handler — /healthz: 200, если ping зависимости прошёл; 503 — если нет.
// Ping реальный, без кэша «всё хорошо»: статус отражает состояние
// прямо сейчас — иначе kill-тест П8 его провалит по определению.
type Handler struct {
	checker Checker
	timeout time.Duration
}

// NewHandler строит хендлер. timeout — верхняя граница ping: зависший
// брокер не должен вешать и health-ручку.
func NewHandler(c Checker, timeout time.Duration) *Handler {
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	return &Handler{checker: c, timeout: timeout}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), h.timeout)
	defer cancel()
	if err := h.checker.Ping(ctx); err != nil {
		http.Error(w, "degraded: "+err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

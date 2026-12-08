// Package obs — сборка наблюдаемости ingestd: HTTP-сервер на MetricsPort
// с /metrics (Prometheus) и /healthz. Отдельный от gRPC-порта: скрейпер
// и probe не ходят в gRPC. Остановка — graceful по контексту.
package obs

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/johnbykov1989/eventpipe/internal/obs/metrics"
)

// Server — наблюдаемый endpoint ingestd.
type Server struct {
	http *http.Server
}

// NewServer собирает сервер: mux с двумя ручками, без лишнего.
// exp — всё, что экспортирует серии в exposition-формат: единый /metrics
// собирает в себя ep_ingested_total и ep_publish_latency_seconds через
// metrics.Aggregate (wiring — в cmd/ingestd/main.go). Интерфейс вместо
// конкретного типа (П24): новые метрики добавляются агрегатом, без правки
// Server. h — health-ручка с реальным ping.
//
// Если h == nil, подставляется дефолтный health-хендлер (200 ok), чтобы
// NewServer не паниковал в тестах, где health-ручка не нужна.
func NewServer(port int, exp metrics.Exporter, h http.Handler) *Server {
	if h == nil {
		h = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		})
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler(exp))
	mux.Handle("/healthz", h)
	return &Server{http: &http.Server{
		Addr:              fmt.Sprintf(":%d", port),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}}
}

// Run слушает до отмены контекста, затем graceful shutdown с дедлайном.
// Правило 9: единственный источник отмены — контекст.
func (s *Server) Run(ctx context.Context) error {
	errCh := make(chan error, 1)
	go func() { errCh <- s.http.ListenAndServe() }()

	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return s.http.Shutdown(shutdownCtx)
}

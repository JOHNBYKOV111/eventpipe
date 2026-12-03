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

	"github.com/johnbykov1989/eventpipe/internal/obs/health"
	"github.com/johnbykov1989/eventpipe/internal/obs/metrics"
)

// Server — наблюдаемый endpoint ingestd.
type Server struct {
	http *http.Server
}

// NewServer собирает сервер: mux с двумя ручками, без лишнего.
// ingested — счётчик ep_ingested_total, h — health-ручка с реальным ping.
func NewServer(port int, ingested *metrics.IngestedCounter, h *health.Handler) *Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler(ingested))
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

// Package ingest содержит gRPC-сервер приёма событий: сервис EventPipe
// (Health; Publish/PublishBatch подключим следующим шагом), интерсепторы
// recover и request-id.
package ingest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	eventpipev1 "github.com/johnbykov1989/eventpipe/internal/eventpipev1"
	"github.com/johnbykov1989/eventpipe/internal/obs/metrics"
	"github.com/johnbykov1989/eventpipe/internal/produce"
)

// RequestIDMetadataKey — имя метадаты, в которой ходит request-id.
const RequestIDMetadataKey = "x-request-id"

// maxRequestIDBytes — лимит длины request-id от клиента.
const maxRequestIDBytes = 128

// Server — реализация сервиса EventPipe. Health пока статический;
// доступность Kafka подключена в П8 через obs-сервер: /healthz с реальным
// ping продюсера живёт на MetricsPort, а не в gRPC-контракте.
type Server struct {
	eventpipev1.UnimplementedEventPipeServer

	// svc — публикация (П6). nil в Health-only режиме (П2/П4):
	// PublishBatch тогда fail-closed, а не паника.
	svc *Service

	// handlerLat — замер латентности хендлера
	// (ep_ingest_handler_latency_seconds). nil — метрика не пишется
	// (Health-only режим и тесты без wiring).
	handlerLat *metrics.HandlerLatency
}

// New создаёт сервис — режим Health-only, как раньше.
func New() *Server { return &Server{} }

// NewWithProducer создаёт сервис с публикацией (П6).
// Продюсер сконфигурирован из config.Kafka (П4), fail-fast прошёл в NewProducer.
func NewWithProducer(p *produce.Producer) *Server {
	return &Server{svc: NewService(p)}
}

// WithMetrics подключает счётчик публикаций (П8) к внутреннему Service.
// Возвращает тот же *Server — для цепочки в wiring. В Health-only режиме
// (svc == nil) метод корректен: счётчику просто некуда подключиться.
func (s *Server) WithMetrics(c *metrics.IngestedCounter) *Server {
	if s.svc != nil {
		s.svc.WithMetrics(c)
	}
	return s
}

// WithLatency подключает замер латентности публикаций (П24) к внутреннему
// Service. Возвращает тот же *Server — для цепочки в wiring. В Health-only
// режиме (svc == nil) метод корректен: замеру некуда подключиться.
func (s *Server) WithLatency(l *metrics.PublishLatency) *Server {
	if s.svc != nil {
		s.svc.WithLatency(l)
	}
	return s
}

// WithHandlerLatency подключает замер времени обработки PublishBatch внутри
// хендлера (ep_ingest_handler_latency_seconds). Возвращает тот же *Server —
// для цепочки в wiring.
func (s *Server) WithHandlerLatency(h *metrics.HandlerLatency) *Server {
	s.handlerLat = h
	return s
}

// Register регистрирует сервис на gRPC-сервере.
func (s *Server) Register(g *grpc.Server) {
	eventpipev1.RegisterEventPipeServer(g, s)
}

// Health — живость сервиса.
func (s *Server) Health(
	ctx context.Context,
	req *eventpipev1.HealthCheckRequest,
) (*eventpipev1.HealthCheckResponse, error) {
	return &eventpipev1.HealthCheckResponse{
		Status: eventpipev1.HealthCheckResponse_SERVING,
	}, nil
}

// PublishBatch — делегация в Service. Один сервис EventPipe на один
// grpc.Server: RegisterEventPipeServer нельзя звать дважды, поэтому
// Service живёт внутри Server, а не регистрируется рядом.
func (s *Server) PublishBatch(
	ctx context.Context,
	req *eventpipev1.PublishBatchRequest,
) (*eventpipev1.PublishBatchResponse, error) {
	if s.svc == nil {
		return nil, status.Error(codes.Internal, "publish not configured")
	}
	if s.handlerLat != nil {
		start := time.Now()
		defer func() { s.handlerLat.Observe(time.Since(start).Seconds()) }()
	}
	return s.svc.PublishBatch(ctx, req)
}

// NewGRPCServer собирает gRPC-сервер с полной цепочкой интерсепторов.
func NewGRPCServer(opts ...grpc.ServerOption) *grpc.Server {
	return grpc.NewServer(append(opts,
		grpc.ChainUnaryInterceptor(RecoverUnaryInterceptor, TraceUnaryInterceptor(), RequestIDUnaryInterceptor),
		grpc.ChainStreamInterceptor(RecoverStreamInterceptor, TraceStreamInterceptor(), RequestIDStreamInterceptor),
	)...)
}

// RecoverUnaryInterceptor превращает панику в codes.Internal, не роняя процесс.
func RecoverUnaryInterceptor(
	ctx context.Context,
	req any,
	_ *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (resp any, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = status.Errorf(codes.Internal, "internal panic: %v", r)
		}
	}()
	return handler(ctx, req)
}

// RecoverStreamInterceptor — то же для стримов.
func RecoverStreamInterceptor(
	srv any,
	ss grpc.ServerStream,
	_ *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = status.Errorf(codes.Internal, "internal panic: %v", r)
		}
	}()
	return handler(srv, ss)
}

// RequestIDUnaryInterceptor берёт x-request-id из метадаты клиента или
// генерирует новый, возвращает его в заголовке ответа и пишет в лог.
func RequestIDUnaryInterceptor(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	ctx, rid := withRequestID(ctx)
	_ = grpc.SetHeader(ctx, metadata.Pairs(RequestIDMetadataKey, rid))
	slog.Info("grpc: запрос", "method", info.FullMethod, "request_id", rid)
	return handler(ctx, req)
}

// RequestIDStreamInterceptor — то же для стримов.
func RequestIDStreamInterceptor(
	srv any,
	ss grpc.ServerStream,
	_ *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) error {
	ctx, rid := withRequestID(ss.Context())
	_ = ss.SetHeader(metadata.Pairs(RequestIDMetadataKey, rid))
	return handler(srv, &requestIDStream{ServerStream: ss, ctx: ctx})
}

// withRequestID достаёт request-id из входящей метадаты (если валиден) или
// генерирует новый и кладёт в контекст.
func withRequestID(ctx context.Context) (context.Context, string) {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get(RequestIDMetadataKey); len(vals) > 0 {
			rid := strings.TrimSpace(vals[0])
			if rid != "" && len(rid) <= maxRequestIDBytes {
				return context.WithValue(ctx, requestIDKey{}, rid), rid
			}
		}
	}
	rid := newRequestID()
	return context.WithValue(ctx, requestIDKey{}, rid), rid
}

type requestIDKey struct{}

// RequestIDFromContext возвращает request-id из контекста (пусто — если нет).
func RequestIDFromContext(ctx context.Context) string {
	rid, _ := ctx.Value(requestIDKey{}).(string)
	return rid
}

// newRequestID — 16 случайных байт в hex; при сбое источника энтропии —
// нанотайм-фолбэк (лучше пустоты, коллизии не критичны).
func newRequestID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("rid-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

// requestIDStream подменяет контекст стрима на обогащённый request-id.
type requestIDStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *requestIDStream) Context() context.Context { return s.ctx }

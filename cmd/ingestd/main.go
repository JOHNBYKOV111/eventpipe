// ingestd — точка входа ingest-сервиса eventpipe.
// П0: флаги, slog, wiring, чистый старт/останов по SIGTERM.
// П2: unary-интерсепторы recover + request-id, регистрация Health-сервиса.
// П3: auth-интерсептор (Bearer epk-...), ключ из конфига, fail-fast на старте.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/johnbykov1989/eventpipe/internal/config"
	"github.com/johnbykov1989/eventpipe/internal/ingest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
)

// gracefulShutdownTimeout — верхняя граница GracefulStop: если зависимости
// висят, процесс обязан уйти сам, а не ждать вечно. Значение на v1
// осознанное: достаточно, чтобы in-flight gRPC-вызовы завершились.
const gracefulShutdownTimeout = 10 * time.Second

func main() {
	if err := run(); err != nil {
		slog.Error("ingestd: fatal", "err", err)
		os.Exit(1)
	}
}

func run() error {
	configPath := flag.String("config", "", "путь к YAML-конфигу")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)
	logger.Info("ingestd: старт",
		"grpc_port", cfg.GRPCPort,
		"metrics_port", cfg.MetricsPort,
		"kafka_topic", cfg.Kafka.Topic,
	)

	// П3: конструируем Authenticator до поднятия listener — fail-fast.
	// Пустой или некорректный dev_key должен ронять старт, а не оставлять
	// сервер без авторизации.
	auth, err := ingest.NewAuthenticator(cfg.Auth.DevKey)
	if err != nil {
		return fmt.Errorf("ingestd: auth: %w", err)
	}

	// Правило 9: единственный источник отмены — контекст.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.GRPCPort))
	if err != nil {
		return fmt.Errorf("ingestd: listen :%d: %w", cfg.GRPCPort, err)
	}

	// П2: recover первым в цепочке — он оборачивает и request-id, и всё,
	// что добавят позже: паника в любом хендлере не валит процесс.
	// П3: auth после recover (recover обязан ловить его паники тоже),
	// но перед остальными интерсепторами: неаутентифицированный запрос
	// не должен доходить до request-id и хендлеров.
	srv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			ingest.RecoverUnaryInterceptor,
			auth.UnaryServerInterceptor(),
			ingest.RequestIDUnaryInterceptor,
		),
		grpc.ChainStreamInterceptor(
			auth.StreamServerInterceptor(),
		),
	)

	// П2: регистрация сервисов, которые раньше регистрировались только в тестах.
	// Стандартный grpc.health.v1.Health + свой EventPipe.
	healthServer := health.NewServer()
	healthServer.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(srv, healthServer)

	ingest.New().Register(srv)

	// П3: reflection — чтобы grpcurl мог вызывать методы без -proto и
	// -import-path: разыменование схемы идёт через сам сервер.
	reflection.Register(srv)

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(lis) }()

	select {
	case err := <-serveErr:
		if !errors.Is(err, grpc.ErrServerStopped) {
			return fmt.Errorf("ingestd: serve: %w", err)
		}
		return nil
	case <-ctx.Done():
	}

	logger.Info("ingestd: сигнал получен, graceful shutdown")

	// GracefulStop с дедлайном: если соединения не уходят — Stop() рубит.
	stopped := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(stopped)
	}()

	select {
	case <-stopped:
		logger.Info("ingestd: остановлен чисто")
		return nil
	case <-time.After(gracefulShutdownTimeout):
		logger.Warn("ingestd: graceful shutdown не завершился, форсирую Stop")
		srv.Stop()
		return nil
	}
}

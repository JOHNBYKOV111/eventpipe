// ingestd — точка входа ingest-сервиса eventpipe.
// П0: флаги, slog, wiring, чистый старт/останов по SIGTERM.
// П2: unary-интерсепторы recover + request-id, регистрация Health-сервиса.
// П3: auth-интерсептор (Bearer epk-...), ключ из конфига, fail-fast на старте.
// П8: продюсер + счётчик ep_ingested_total + obs-сервер (/metrics, /healthz).
// П21: graceful shutdown с фиксированным порядком закрытия. Для ingestd
// применимы ступени: in-flight (GracefulStop дожидает активные
// PublishBatch с дедлайном) → продюсер flush (недоставленные записи
// буфера дожимаются; превышение дедлайна — ошибка Flush, она
// логируется Warn — «не исчезают молча») → Close. Коммит офсетов и
// pgxpool здесь не применимы (нет консюмера и хранилища) — их порядок
// закреплён в cmd/consumerd/main.go. Бюджет выключения общий: flush
// получает остаток gracefulShutdownTimeout после дожима gRPC.
// П24: гистограмма ep_publish_latency_seconds, единый /metrics через
// metrics.Aggregate (обе серии скрейпер видит с первой выборки).
// П34: pprof-сервер на :6060 для профилирования под нагрузкой.
// В Docker bind на все интерфейсы (":6060") — проброс compose достучаться
// может только так: Docker форвардит на сетевой интерфейс контейнера,
// а не на его loopback.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"

	// #nosec G108 — pprof для локальной диагностики dev-стенда; наружу не экспонируется.
	_ "net/http/pprof"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/johnbykov1989/eventpipe/internal/config"
	"github.com/johnbykov1989/eventpipe/internal/ingest"
	"github.com/johnbykov1989/eventpipe/internal/obs"
	"github.com/johnbykov1989/eventpipe/internal/obs/health"
	"github.com/johnbykov1989/eventpipe/internal/obs/metrics"
	"github.com/johnbykov1989/eventpipe/internal/obs/tracing"
	"github.com/johnbykov1989/eventpipe/internal/produce"
	"google.golang.org/grpc"
	grpchealth "google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
)

// gracefulShutdownTimeout — верхняя граница GracefulStop: если зависимости
// висят, процесс обязан уйти сам, а не ждать вечно. Значение на v1
// осознанное: достаточно, чтобы in-flight gRPC-вызовы завершились.
// П21: это же бюджет на flush продюсера — flush получает остаток
// бюджета после дожима gRPC, выключение не растягивается бесконечно.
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

	// П25: трейсинг (OTLP/HTTP → Jaeger). Shutdown — defer: выполняется
	// последним, flush экспортёра после GracefulStop и Close продюсера.
	tp, err := tracing.Setup(context.Background(), "ingestd", "v1")
	if err != nil {
		return fmt.Errorf("ingestd: tracing: %w", err)
	}
	defer func() {
		shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if serr := tracing.Shutdown(shCtx, tp); serr != nil {
			slog.Warn("ingestd: tracing shutdown", "err", serr)
		}
	}()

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
		"kafka_brokers", cfg.Kafka.Brokers, // диагностика П29
	)

	// П3: конструируем Authenticator до поднятия listener — fail-fast.
	// Пустой или некорректный dev_key должен ронять старт, а не оставлять
	// сервер без авторизации.
	auth, err := ingest.NewAuthenticator(cfg.Auth.DevKey)
	if err != nil {
		return fmt.Errorf("ingestd: auth: %w", err)
	}

	// П8: продюсер до поднятия listener — fail-fast: мёртвый брокер роняет
	// старт (Ping внутри NewProducer), а не оставляет сервер живым
	// с мёртвой Kafka.
	producer, err := produce.NewProducer(cfg.Kafka)
	if err != nil {
		return fmt.Errorf("ingestd: producer: %w", err)
	}

	// П8: счётчик один на процесс: ingest инкрементирует, obs экспортирует.
	counter := metrics.NewIngested()

	// П24: гистограмма длительности публикации — один на процесс:
	// ingest наблюдает, obs экспортирует той же агрегатной рукой.
	publishLat := metrics.NewPublishLatency()

	// Замер латентности хендлера PublishBatch — один на процесс:
	// сервер наблюдает время обработки RPC без транспорта, obs экспортирует.
	handlerLat := metrics.NewHandlerLatency()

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

	// П8/П24: obs-сервер на MetricsPort: /metrics — единый экспорт
	// ep_ingested_total, ep_publish_latency_seconds и
	// ep_ingest_handler_latency_seconds (Aggregate, nil-частей нет —
	// все метрики обязательны), /healthz с реальным ping продюсера.
	// Дедлайн ping — дефолт ручки (3с).
	obsSrv := obs.NewServer(cfg.MetricsPort, metrics.NewAggregate(counter, publishLat, handlerLat), health.NewMatrix(0, health.NamedCheck{Name: "kafka", Check: producer}))
	go func() {
		if err := obsSrv.Run(ctx); err != nil {
			logger.Error("ingestd: obs-сервер", "err", err)
		}
	}()
	logger.Info("ingestd: obs-сервер поднят", "port", cfg.MetricsPort)

	// П34: pprof-сервер на :6060 — для разработчика и локального
	// нагрузочного прогона. В Docker bind на все интерфейсы: проброс
	// порта compose приходит на сетевой интерфейс контейнера, а не на
	// его loopback — с "localhost:6060" curl с хоста получал пустоту.
	// #nosec G114 — дебаг-сервер pprof в dev-стенде за пробросом compose;
	// таймауты критичны для публичных HTTP-эндпоинтов, здесь — читалка профайлов.
	go func() {
		// #nosec G114 — см. комментарий выше: dev-стенд, без таймаутов осознанно.
		if err := http.ListenAndServe(":6060", nil); err != nil {
			slog.Warn("ingestd: pprof-сервер", "err", err)
		}
	}()

	// П2: регистрация сервисов, которые раньше регистрировались только в тестах.
	// Стандартный grpc.health.v1.Health + свой EventPipe.
	healthServer := grpchealth.NewServer()
	healthServer.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(srv, healthServer)

	// П8/П24: сервис с публикацией (П6), счётчиком публикаций, замером
	// длительности публикации и замером латентности хендлера.
	// Health-only New() остаётся в ingest для тестов.
	ingest.NewWithProducer(producer).WithMetrics(counter).WithLatency(publishLat).WithHandlerLatency(handlerLat).Register(srv)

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
	signalAt := time.Now()

	// П21, ступень 1 — in-flight: GracefulStop дожидает активные
	// PublishBatch до ответа клиенту (acks=all внутри Publish уже
	// подтверждён брокером — для клиента вызов завершён честно).
	stopped := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(stopped)
	}()

	select {
	case <-stopped:
		logger.Info("ingestd: остановлен чисто")
	case <-time.After(gracefulShutdownTimeout):
		logger.Warn("ingestd: graceful shutdown не завершился, форсирую Stop")
		srv.Stop()
	}

	// П21, ступень 2 — продюсер flush: дожим недоставленных записей
	// буфера. Дедлайн — остаток бюджета выключения: flush не растягивает
	// выключение бесконечно. Ошибка Flush — Warn: недоставленные
	// не исчезают молча (клиент уже получил ответ — фиксация на стороне
	// продюсера, at-least-once до брокера обеспечен acks=all). Без
	// превышения дедлайна flush возвращает nil и Close не теряет ничего.
	if remaining := gracefulShutdownTimeout - time.Since(signalAt); remaining > 0 {
		flushCtx, cancelFlush := context.WithTimeout(context.Background(), remaining)
		if err := producer.Flush(flushCtx); err != nil {
			logger.Warn("ingestd: flush продюсера не дожал буфер", "err", err)
		}
		cancelFlush()
	} else {
		logger.Warn("ingestd: бюджет выключения исчерпан на дожиме gRPC — продюсер закрыт без flush")
	}
	// П21, ступень 3 — Close: после flush; Close без Flush терял бы
	// недоставленные молча, порядок Flush → Close обязателен (П21,
	// комментарий produce.Producer).
	producer.Close()
	logger.Info("ingestd: продюсер закрыт")
	return nil
}

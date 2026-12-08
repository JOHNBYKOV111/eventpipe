// consumerd — точка входа консюмера eventpipe.
// П0: флаги, slog, старт/останов по SIGTERM, чистое завершение.
// П13: consume.Consumer (KIP-848) — poll-петля, воркеры на партиции.
// П14: wiring с хранилищем: миграции, пул pgx, handler → Postgres
// (repo.Batcher). Коммитер офсетов — отдельная задача: CommitOnClose=true
// (финальный коммит при чистой остановке).
// П17: дедуп-фильтр перед хранилищем (Redis SET NX EX) + экспорт
// дедуп-метрик на /metrics. Fail-open семантика: недоступный Redis
// НЕ блокирует старт и обработку — дубли держит уникальный индекс
// (source,id), деградация видна в ep_dedup_failures_total.
// П19: DLQ-маршрут ядовитых записей: очередь consume.PoisonQueue
// (ретрай до dlq.max_retries, затем публикация в events.dlq с
// заголовками-причинами) + produce.DLQWriter против реального Kafka.
// Отказ DLQ-писателя не роняет поток: батч не коммитится, запись
// доедет повторно (fail-closed путь данных).
// П20: периодический коммит обработанных офсетов включается секцией
// kafka.consumer (commit_interval): окно повторной доставки после
// SIGKILL ограничено этим интервалом (SIGKILL не запускает финальный
// коммит) — рестарт перечитает некоммиченное, дедуп П17 и уникальный
// индекс гасят дубли.
// П21: graceful shutdown с фиксированным порядком закрытия:
// in-flight (Run дожимает воркеры на дожимном контексте, лимит
// kafka.consumer.shutdown_timeout) → коммит офсетов (Close,
// CommitOnClose) → pgxpool → продюсер (DLQ-клиент). Превышение дожима
// логируется по InterruptedBatches — не висит молча. Прерванные батчи
// не потеряны: рестарт перечитает их, дедуп П17 отсечёт повторы.
// DLQ-писатель синхронен (ProduceSync) — его буфер к закрытию пуст,
// flush-фазы не требует.
// П24: наблюдаемость поверх швов consume (obs.go): ep_dlq_total —
// обёртка DLQ-писателя, ep_store_batch_size — обёртка хендлера,
// ep_consumer_lag / ep_dlq_lag — опросчик lag через kadm поверх DLQ-клиента
// (второе подключение к Kafka не заводим). Единый /metrics: все серии
// consumerd через metrics.Aggregate.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/johnbykov1989/eventpipe/internal/config"
	"github.com/johnbykov1989/eventpipe/internal/consume"
	"github.com/johnbykov1989/eventpipe/internal/dedup"
	"github.com/johnbykov1989/eventpipe/internal/obs/health"
	"github.com/johnbykov1989/eventpipe/internal/obs/metrics"
	"github.com/johnbykov1989/eventpipe/internal/obs/tracing"
	"github.com/johnbykov1989/eventpipe/internal/produce"
	"github.com/johnbykov1989/eventpipe/internal/retry"
	"github.com/johnbykov1989/eventpipe/internal/store"
	"github.com/johnbykov1989/eventpipe/internal/store/repo"
	"github.com/redis/go-redis/v9"
)

func main() {
	if err := run(); err != nil {
		slog.Error("consumerd: fatal", "err", err)
		os.Exit(1)
	}
}

func run() error {
	configPath := flag.String("config", "", "путь к YAML-конфигу")
	flag.Parse()

	// П25: трейсинг. Экспорт — OTLP/HTTP в Jaeger (endpoint из
	// OTEL_EXPORTER_OTLP_ENDPOINT, по умолчанию localhost:4318). Shutdown —
	// defer: выполнится последним в run(), после всех прочих закрытий —
	// flush остатков батчера экспортёра.
	tp, err := tracing.Setup(context.Background(), "consumerd", "v1")
	if err != nil {
		return fmt.Errorf("consumerd: tracing: %w", err)
	}
	defer func() {
		shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if serr := tracing.Shutdown(shCtx, tp); serr != nil {
			slog.Warn("consumerd: tracing shutdown", "err", serr)
		}
	}()

	// Обработчик сигналов ставим ДО любого вывода (П0): тесты следят за
	// стартовой строкой лога и шлют SIGTERM сразу после неё.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)
	logger.Info("consumerd: старт",
		"group_id", cfg.Kafka.GroupID,
		"topic", cfg.Kafka.Topic,
		"partitions", cfg.Kafka.Partitions,
	)

	// П10: схема должна существовать до первой записи: миграции — до
	// консюмера, fail-fast на старте, а не на первом батче.
	if err := store.MigrateUp(cfg.Postgres.MigrateDSN); err != nil {
		return fmt.Errorf("consumerd: migrate: %w", err)
	}
	pool, err := store.NewPool(ctx, cfg.Postgres.DSN, cfg.Postgres.MaxConns)
	if err != nil {
		return fmt.Errorf("consumerd: pool: %w", err)
	}
	// П21: порядок закрытия — pgxpool закрывается ЯВНО после финального
	// коммита и до продюсера (DLQ-клиента). defer здесь остаётся только
	// страховкой ранних ошибок (двойной Close pgxpool идемпотентен);
	// боевой порядок обеспечивает явный вызов после consumer.Close.
	defer pool.Close()

	// П17: Redis-клиент дедупа. Старт НЕ блокируем при недоступном Redis
	// (осознанное решение v1, fail-open): конвейер обязан переживать смерть
	// Redis; если ping не удался — предупреждение, счётчик деградации
	// покажет реальное состояние. В отличие от Postgres здесь нет
	// fail-fast: Postgres — истина конвейера, Redis — оптимизация.
	// Таймауты клиента обязательны: без них SetNX в чёрной дыре висел бы
	// бесконечно и блокировал обработку — нарушение fail-open.
	rdb := redis.NewClient(&redis.Options{
		Addr:         cfg.Redis.Addr,
		Password:     cfg.Redis.Password,
		DB:           cfg.Redis.DB,
		DialTimeout:  3 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
	})
	defer func() { _ = rdb.Close() }()
	if err := rdb.Ping(ctx).Err(); err != nil {
		logger.Warn("consumerd: redis недоступен на старте — дедуп в fail-open",
			"addr", cfg.Redis.Addr, "err", err)
	}

	dedupMetrics := metrics.NewDedup()

	// П24: объекты метрик consumerd — один на процесс: обёртки инкрементируют,
	// опросчик lag выставляет gauge, serveMetrics экспортирует всё агрегатом.
	dlqCounter := metrics.NewDLQ()
	storeBatch := metrics.NewStoreBatchSize()
	consumerLag := metrics.NewLagGauge(metrics.MetricConsumerLag)
	dlqLag := metrics.NewLagGauge(metrics.MetricDlqLag)

	// П19: DLQ-писатель против реального Kafka. Отдельный kgo-клиент:
	// DLQ-публикация не должна зависеть от жизненного цикла других
	// компонентов (клиент живёт столько же, сколько консюмер). Пинг
	// брокеров на старте НЕ обязателен (в отличие от Postgres): клиент
	// сам переподключается, а отказ писателя в рантайме ловится
	// fail-closed семантикой OnPoison — батч не коммитится, запись
	// доедет повторно.
	// П21: закрытие DLQ-клиента — последняя ступень shutdown (после
	// pgxpool): продюсер flush. Писатель синхронен (ProduceSync) — его
	// буфер к моменту закрытия пуст, отдельный Flush не нужен; Close
	// после закрытия пула — по порядку П21.
	dlqClient, err := kgo.NewClient(kgo.SeedBrokers(cfg.Kafka.Brokers...))
	if err != nil {
		return fmt.Errorf("consumerd: dlq client: %w", err)
	}
	// Close у kgo.Client не возвращает значение — обёртка с `_ =` здесь
	// ошибка компиляции (потрачено на ней в первом прогоне).
	defer dlqClient.Close()

	dlqWriter, err := produce.NewDLQWriter(dlqClient, cfg.DLQ.Topic)
	if err != nil {
		return fmt.Errorf("consumerd: dlq writer: %w", err)
	}
	// П24: считающий писатель — шов без правки consume (правило 2):
	// consume по-прежнему принимает consume.DLQWriter, инкремент
	// ep_dlq_total — только по подтверждению публикации.
	poisonQ, err := consume.NewPoisonQueue(cfg.DLQ.MaxRetries, dlqCountWriter{inner: dlqWriter, c: dlqCounter})
	if err != nil {
		return fmt.Errorf("consumerd: poison queue: %w", err)
	}
	// П19: паузы между попытками декодирования poison-записи — политика
	// П18 из секции retry (консюмерская, в отличие от kafka.producer.retry).
	poisonRetry := retry.NewPolicy(
		cfg.Retry.MaxAttempts,
		time.Duration(cfg.Retry.InitialBackoff),
		time.Duration(cfg.Retry.MaxBackoff),
		cfg.Retry.Jitter,
	)

	// П17: цепочка хендлеров: дедуп-фильтр → хранилище. Дубликаты
	// отбрасываются до Postgres; ошибка Redis переводит событие в
	// fail-open; компенсация DEL при ошибке записи — внутри фильтра.
	// П19: poison-записи НЕ проходят эту цепочку — их судьбу решает
	// воркер (Options.Poison): нормальные события батча идут в handler
	// немедленно, ядовитые — в очередь (поток не блокируется).
	// П20: CommitInterval из секции kafka.consumer — периодический коммит
	// обработанных офсетов: ограничивает окно повторной доставки после
	// SIGKILL (при смерти процесса коммится только то, что уже успел
	// коммитер; остальное рестарт перечитает — дедуп отсекает дубли).
	// П21: ShutdownTimeout из секции kafka.consumer — лимит дожима
	// in-flight после SIGTERM: воркеры доделывают батчи, превышение —
	// логируется владельцем, прерванные батчи доедут после рестарта.
	// П24: observer-обёртка вокруг всего хендлера: ep_store_batch_size —
	// размер батча партиции, доставленного в хранилище, до передачи вниз.
	consumer, err := consume.New(consume.Options{
		Brokers: cfg.Kafka.Brokers,
		Topic:   cfg.Kafka.Topic,
		GroupID: cfg.Kafka.GroupID,
		Handler: traceStoreHandler(observeStoreBatch(storeBatch,
			consume.NewDedupFilter(
				dedup.NewClient(rdb, time.Duration(cfg.Redis.DedupTTL)),
				dedupMetrics,
				consume.NewStoreHandler(repo.NewBatcher(pool)),
			),
		),
		),
		Poison:          poisonQ,
		PoisonRetry:     poisonRetry,
		CommitInterval:  time.Duration(cfg.Kafka.Consumer.CommitInterval),
		CommitOnClose:   true,
		ShutdownTimeout: time.Duration(cfg.Kafka.Consumer.ShutdownTimeout),
	})
	if err != nil {
		return fmt.Errorf("consumerd: consumer: %w", err)
	}

	// П24: опросчик lag поверх существующего DLQ-клиента: kadm-запросы
	// (end/start/committed offsets) идут по тем же соединениям — второй
	// пул не заводим. Ошибка опроса не роняет консюмер (метрики — не путь
	// данных), gauge держит последнее значение.
	go newLagPoller(dlqClient,
		cfg.Kafka.Topic,
		cfg.Kafka.GroupID,
		cfg.DLQ.Topic,
		consumerLag, dlqLag, logger,
	).Run(ctx)

	// П17/П24: единый /metrics — все серии consumerd одним агрегатом:
	// дедуп (П17), DLQ и размеры батчей и lag (П24). Bind-ошибка не роняет
	// конвейер (Warn, осознанно): metrics — наблюдаемость, а не путь
	// данных; порт может быть занят в тестовом окружении вторым сервисом.
	// П26: health-матрица зависимостей: kafka (тот же kgo-клиент, что и
	// DLQ-писатель и lag-поллер — второй пул не заводим) + redis (дедуп).
	// 200 — все живы; 503 — хоть одна деградировала. Деградация Redis
	// не останавливает поток (fail-open П17) — только состояние health.
	healthM := health.NewMatrix(0,
		health.NamedCheck{Name: "kafka", Check: kafkaCheck{cl: dlqClient}},
		health.NamedCheck{Name: "redis", Check: redisCheck{r: rdb}},
	)

	go serveMetrics(ctx, cfg.MetricsPort,
		metrics.NewAggregate(dedupMetrics, dlqCounter, storeBatch, consumerLag, dlqLag),
		healthM,
		logger)

	runDone := make(chan error, 1)
	go func() { runDone <- consumer.Run(ctx) }()

	<-ctx.Done()
	logger.Info("consumerd: сигнал получен, graceful shutdown")

	// П21-порядок остановки:
	// 1) in-flight: дождаться Run — poll-петля мертва, воркеры дожимают
	//    батчи на shutdown-контексте в пределах ShutdownTimeout;
	// 2) коммит: Close (CommitOnClose) коммитит всё дожатое;
	// 3) pgxpool: явный Close после коммита;
	// 4) продюсер: defer dlqClient.Close — последняя ступень.
	// Финальный коммит до закрытия клиента — семантика «после коммита —
	// одна».
	if err := <-runDone; err != nil && ctx.Err() == nil {
		return fmt.Errorf("consumerd: run: %w", err)
	}
	// П21: превышение дожима — не сбой (прерванные батчи доедут после
	// рестарта), но и не тишина: логируем факт и счётчик.
	if consumer.GraceExceeded() {
		logger.Warn("consumerd: дожим in-flight превышен, прерванные батчи доедут после рестарта",
			"shutdown_timeout", time.Duration(cfg.Kafka.Consumer.ShutdownTimeout),
			"interrupted_batches", consumer.InterruptedBatches())
	}
	if err := consumer.Close(context.Background()); err != nil {
		logger.Warn("consumerd: финальный коммит не удался", "err", err)
	}
	// 3) pgxpool: после коммита, до продюсера (порядок П21).
	pool.Close()
	logger.Info("consumerd: остановлен чисто")
	return nil
}

// serveMetrics — HTTP-сервер единого /metrics (П17/П24): все серии
// consumerd в exposition-формате через Exporter (Aggregate). Завершается
// по отмене ctx (graceful shutdown консюмера), ошибки Accept — только лог.
func serveMetrics(ctx context.Context, port int, exp metrics.Exporter, healthM http.Handler, logger *slog.Logger) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler(exp))
	mux.Handle("/healthz", healthM)
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		logger.Warn("consumerd: metrics-сервер не поднялся", "port", port, "err", err)
		return
	}
	logger.Info("consumerd: metrics-сервер слушает", "port", port)
	go func() {
		<-ctx.Done()
		// Безопасное завершение после отмены ctx: shutdown обязан
		// отработать и после Cancel — WithoutCancel снимает связь с
		// жизненным циклом, но сохраняет значения.
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
		logger.Warn("consumerd: metrics-сервер остановился", "err", err)
	}
}

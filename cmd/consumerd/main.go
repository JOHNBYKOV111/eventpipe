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
	"github.com/johnbykov1989/eventpipe/internal/obs/metrics"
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
	poisonQ, err := consume.NewPoisonQueue(cfg.DLQ.MaxRetries, dlqWriter)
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
	consumer, err := consume.New(consume.Options{
		Brokers: cfg.Kafka.Brokers,
		Topic:   cfg.Kafka.Topic,
		GroupID: cfg.Kafka.GroupID,
		Handler: consume.NewDedupFilter(
			dedup.NewClient(rdb, time.Duration(cfg.Redis.DedupTTL)),
			dedupMetrics,
			consume.NewStoreHandler(repo.NewBatcher(pool)),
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

	// П17: экспорт дедуп-метрик на /metrics. Bind-ошибка не роняет
	// конвейер (Warn, осознанно): metrics — наблюдаемость, а не путь
	// данных; порт может быть занят в тестовом окружении вторым сервисом.
	go serveMetrics(ctx, cfg.MetricsPort, dedupMetrics, logger)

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

// serveMetrics — HTTP-сервер дедуп-метрик: ep_dedup_total{result} и
// ep_dedup_failures_total в exposition-формате. Завершается по отмене ctx
// (graceful shutdown консюмера), ошибки Accept — только лог.
func serveMetrics(ctx context.Context, port int, dc *metrics.DedupCounter, logger *slog.Logger) {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		dc.WritePrometheus(w)
	})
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

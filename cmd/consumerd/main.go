// consumerd — точка входа консьюмера eventpipe.
// П0: флаги, slog, старт/останов по SIGTERM, чистое завершение.
// П13: consume.Consumer (KIP-848) — poll-петля, воркеры на партиции.
// П14: wiring с хранилищем: миграции, пул pgx, handler → Postgres
// (repo.Batcher). Коммитер офсетов — отдельная задача: здесь
// CommitOnClose=true (финальный коммит при чистой остановке),
// периодический коммит появится вместе с kafka.consumer-секцией конфига.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/johnbykov1989/eventpipe/internal/config"
	"github.com/johnbykov1989/eventpipe/internal/consume"
	"github.com/johnbykov1989/eventpipe/internal/store"
	"github.com/johnbykov1989/eventpipe/internal/store/repo"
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
	defer pool.Close()

	// П14: consume → store. Батчевый апсерт обработанных событий.
	consumer, err := consume.New(consume.Options{
		Brokers:       cfg.Kafka.Brokers,
		Topic:         cfg.Kafka.Topic,
		GroupID:       cfg.Kafka.GroupID,
		Handler:       consume.NewStoreHandler(repo.NewBatcher(pool)),
		CommitOnClose: true,
	})
	if err != nil {
		return fmt.Errorf("consumerd: consumer: %w", err)
	}

	runDone := make(chan error, 1)
	go func() { runDone <- consumer.Run(ctx) }()

	<-ctx.Done()
	logger.Info("consumerd: сигнал получен, graceful shutdown")

	// П13-порядок остановки: дождаться Run, затем Close (финальный коммит
	// офсетов до закрытия клиента — семантика «после коммита — одна»).
	if err := <-runDone; err != nil && ctx.Err() == nil {
		return fmt.Errorf("consumerd: run: %w", err)
	}
	if err := consumer.Close(context.Background()); err != nil {
		logger.Warn("consumerd: финальный коммит не удался", "err", err)
	}
	logger.Info("consumerd: остановлен чисто")
	return nil
}

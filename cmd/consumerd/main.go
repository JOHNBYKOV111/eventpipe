// consumerd — точка входа консьюмера eventpipe.
// П0: флаги, slog, старт/останов по SIGTERM. Kafka-консьюмер подключается
// на П13 — здесь только жизненный цикл и чистая остановка.
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/johnbykov1989/eventpipe/internal/config"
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

	// Обработчик сигналов ставим ДО любого вывода: тесты следят за
	// стартовой строкой лога и шлют SIGTERM сразу после неё. Если
	// NotifyContext вызвать позже, сигнал попадёт в дефолтный обработчик
	// и процесс умрёт по сигналу вместо чистого завершения (гонка).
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

	// П13: здесь появится errgroup воркеров на партицию.
	<-ctx.Done()

	logger.Info("consumerd: остановлен чисто")
	return nil
}

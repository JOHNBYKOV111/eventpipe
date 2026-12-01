// loadgen — CLI-обёртка над пакетом loadgen: флаги, gRPC-соединение, сигналы.
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	eventpipev1 "github.com/johnbykov1989/eventpipe/internal/eventpipev1"
	"github.com/johnbykov1989/eventpipe/internal/loadgen"
)

func main() {
	var (
		endpoint = flag.String("endpoint", "localhost:50051", "адрес ingestd")
		count    = flag.Int("n", 10, "сколько событий опубликовать")
		timeout  = flag.Duration("timeout", 30*time.Second, "общий лимит времени")
	)
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	conn, err := grpc.NewClient(*endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		logger.Error("loadgen: dial", "err", err)
		os.Exit(1)
	}
	defer func() { _ = conn.Close() }()

	client := eventpipev1.NewEventPipeClient(conn)
	logger.Info("loadgen: старт", "endpoint", *endpoint, "count", *count)

	unixMilli := time.Now().UnixMilli()
	published, err := loadgen.Run(ctx, loadgen.RunOptions{
		Count:  *count,
		Logger: logger,
		PublishFn: func(seq int) error {
			req, err := loadgen.BuildPublishRequest(unixMilli, int64(seq))
			if err != nil {
				return err
			}
			resp, err := client.Publish(ctx, req)
			if err != nil {
				return err
			}
			logger.Info("loadgen: опубликовано", "id", resp.GetId(),
				"partition", resp.GetPartition(), "offset", resp.GetOffset())
			return nil
		},
	})
	if err != nil {
		logger.Error("loadgen: остановлен с ошибкой", "published", published, "err", err)
		os.Exit(1)
	}

	logger.Info("loadgen: остановлен чисто", "published", published)
}

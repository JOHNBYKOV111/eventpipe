// loadgen — CLI-обёртка: флаги, gRPC-соединение, параллельная публикация батчами.
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	eventpipev1 "github.com/johnbykov1989/eventpipe/internal/eventpipev1"
	"github.com/johnbykov1989/eventpipe/internal/loadgen"
)

func main() {
	var (
		endpoint = flag.String("endpoint", "localhost:50051", "адрес ingestd")
		count    = flag.Int("n", 30000, "сколько событий опубликовать")
		timeout  = flag.Duration("timeout", 240*time.Second, "общий лимит времени")
		authKey  = flag.String("key", "", "dev-ключ (Bearer epk-...); пусто — без auth")
		batch    = flag.Int("batch", 100, "событий в одном PublishBatch (1–100)")
		workers  = flag.Int("workers", 16, "параллельных публикаторов")
	)
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	if *authKey != "" {
		unaryAuth := func(ctx context.Context, method string, req, reply any,
			cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			return invoker(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+*authKey),
				method, req, reply, cc, opts...)
		}
		streamAuth := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn,
			method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			return streamer(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+*authKey),
				desc, cc, method, opts...)
		}
		opts = append(opts, grpc.WithUnaryInterceptor(unaryAuth), grpc.WithStreamInterceptor(streamAuth))
	}

	conn, err := grpc.NewClient(*endpoint, opts...)
	if err != nil {
		logger.Error("loadgen: dial", "err", err)
		os.Exit(1)
	}
	defer func() { _ = conn.Close() }()

	client := eventpipev1.NewEventPipeClient(conn)
	logger.Info("loadgen: старт", "endpoint", *endpoint, "count", *count,
		"batch", *batch, "workers", *workers)

	unixMilli := time.Now().UnixMilli()

	type batchJob struct{ start, size int }
	numBatches := (*count + *batch - 1) / *batch
	jobs := make(chan batchJob)
	go func() {
		defer close(jobs)
		for i := 0; i < numBatches; i++ {
			start := i * *batch
			size := *batch
			if start+size > *count {
				size = *count - start
			}
			jobs <- batchJob{start: start, size: size}
		}
	}()

	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		published int64
	)

	// Отдельный репортёр прогресса каждые 5 секунд.
	done := make(chan struct{})
	defer close(done)
	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				mu.Lock()
				n := published
				mu.Unlock()
				logger.Info("loadgen: прогресс", "published", n)
			case <-done:
				return
			}
		}
	}()

	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobs {
				events := make([]*eventpipev1.Event, 0, job.size)
				for i := 0; i < job.size; i++ {
					req, err := loadgen.BuildPublishRequest(unixMilli, int64(job.start+i))
					if err != nil {
						logger.Error("loadgen: событие не собрано", "seq", job.start+i, "err", err)
						continue
					}
					events = append(events, req.GetEvent())
				}
				if len(events) == 0 {
					continue
				}
				if _, err := client.PublishBatch(ctx, &eventpipev1.PublishBatchRequest{Events: events}); err != nil {
					logger.Error("loadgen: ошибка батча", "start", job.start, "err", err)
					continue
				}
				mu.Lock()
				published += int64(len(events))
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	logger.Info("loadgen: остановлен", "published", published)
}

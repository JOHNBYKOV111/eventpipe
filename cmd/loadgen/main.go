// loadgen — CLI-обёртка: флаги, gRPC-соединение, параллельная публикация батчами,
// сбор статистики (RPS, p99 latency) для П34 (Load).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"sort"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	eventpipev1 "github.com/johnbykov1989/eventpipe/internal/eventpipev1"
	"github.com/johnbykov1989/eventpipe/internal/loadgen"
)

// batchJob — одна порция событий (start — индекс первого события, size — размер).
type batchJob struct{ start, size int }

// latencyRecorder — потокобезопасный сборщик задержек публикации.
type latencyRecorder struct {
	mu sync.Mutex
	d  []time.Duration
}

func (r *latencyRecorder) add(d time.Duration) {
	r.mu.Lock()
	r.d = append(r.d, d)
	r.mu.Unlock()
}

// percentile возвращает p-й перцентиль задержек.
func (r *latencyRecorder) percentile(p float64) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.d) == 0 {
		return 0
	}
	sorted := make([]time.Duration, len(r.d))
	copy(sorted, r.d)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}

// count возвращает число записанных задержек.
func (r *latencyRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.d)
}

// result — то, что уходит в JSON-файл и в итоговый лог.
// Все метрики — числами: их парсит loadgen.sh и сравнивает awk.
type result struct {
	Published    int64   `json:"published"`
	ElapsedSec   float64 `json:"elapsed_seconds"`
	RPS          float64 `json:"rps"`
	P99LatencyMs float64 `json:"p99_latency_ms"`
	P50LatencyMs float64 `json:"p50_latency_ms"`
	Batches      int     `json:"batches"`
	Workers      int     `json:"workers"`
	Batch        int     `json:"batch"`
	DurationSec  float64 `json:"duration_seconds,omitempty"`
	RequestedN   int     `json:"requested_n,omitempty"`
}

func main() {
	var (
		endpoint = flag.String("endpoint", "localhost:50051", "адрес ingestd")
		count    = flag.Int("n", 0, "сколько событий опубликовать; 0 — использовать -duration")
		duration = flag.Duration("duration", 0, "длительность нагрузки (например, 12m); 0 — использовать -n")
		outPath  = flag.String("out", "", "файл для итогового JSON; пусто — только лог")
		rpsLimit = flag.Float64("rps", 0, "целевой RPS (0 — без ограничения, максимум)")
		timeout  = flag.Duration("timeout", 4*time.Hour, "общий лимит времени")
		authKey  = flag.String("key", "", "dev-ключ (Bearer epk-...); пусто — без auth")
		batch    = flag.Int("batch", 100, "событий в одном PublishBatch (1–100)")
		workers  = flag.Int("workers", 16, "параллельных публикаторов")
	)
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	if *count <= 0 && *duration <= 0 {
		// Дефолт soak-профиля П34: 12 минут.
		*duration = 12 * time.Minute
	}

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
	startTime := time.Now()
	unixMilli := startTime.UnixMilli()
	rec := &latencyRecorder{}

	durationStr := ""
	if *duration > 0 {
		durationStr = duration.String()
	}
	logger.Info("loadgen: старт",
		"endpoint", *endpoint,
		"count", *count,
		"duration", durationStr,
		"rps_limit", *rpsLimit,
		"batch", *batch,
		"workers", *workers)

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

	// deadline — для режима по длительности (ноль = не ограничено).
	var deadline time.Time
	if *duration > 0 {
		deadline = startTime.Add(*duration)
	}

	// limit — интервал между батчами при ограничении RPS (ноль = без лимита).
	var batchInterval time.Duration
	if *rpsLimit > 0 {
		batchInterval = time.Duration(float64(time.Second) * float64(*batch) / *rpsLimit)
	}

	// Генератор работ: в режиме -n — конечный, в режиме -duration — бесконечный.
	jobs := make(chan batchJob)
	go func() {
		defer close(jobs)
		if *count > 0 {
			numBatches := (*count + *batch - 1) / *batch
			for i := 0; i < numBatches; i++ {
				start := i * *batch
				size := *batch
				if start+size > *count {
					size = *count - start
				}
				jobs <- batchJob{start: start, size: size}
			}
			return
		}
		if batchInterval == 0 {
			// Без ограничения RPS — гони без пауз.
			seq := 0
			for {
				if !deadline.IsZero() && time.Now().After(deadline) {
					return
				}
				jobs <- batchJob{start: seq, size: *batch}
				seq += *batch
			}
		}
		// Режим -duration с ограничением RPS: график батчей отсчитывается от startTime,
		// а не от прошлого батча — погрешность сна и передачи батча воркерам
		// гасится следующим сном и не накапливается.
		for i := 0; ; i++ {
			next := startTime.Add(time.Duration(i+1) * batchInterval)
			if !deadline.IsZero() && next.After(deadline) {
				return
			}
			if d := time.Until(next); d > 0 {
				time.Sleep(d)
			}
			jobs <- batchJob{start: i * *batch, size: *batch}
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
				t0 := time.Now()
				if _, err := client.PublishBatch(ctx, &eventpipev1.PublishBatchRequest{Events: events}); err != nil {
					logger.Error("loadgen: ошибка батча", "start", job.start, "err", err)
					continue
				}
				rec.add(time.Since(t0))

				mu.Lock()
				published += int64(len(events))
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	elapsed := time.Since(startTime)
	durationSec := 0.0
	if *duration > 0 {
		durationSec = duration.Seconds()
	}
	res := result{
		Published:    published,
		ElapsedSec:   elapsed.Seconds(),
		RPS:          float64(published) / elapsed.Seconds(),
		P99LatencyMs: float64(rec.percentile(0.99)) / float64(time.Millisecond),
		P50LatencyMs: float64(rec.percentile(0.50)) / float64(time.Millisecond),
		Batches:      rec.count(),
		Workers:      *workers,
		Batch:        *batch,
		DurationSec:  durationSec,
		RequestedN:   *count,
	}

	logger.Info("loadgen: остановлен",
		"published", res.Published,
		"elapsed", elapsed.String(),
		"rps", res.RPS,
		"p99_latency_ms", res.P99LatencyMs,
		"p50_latency_ms", res.P50LatencyMs,
		"batches", res.Batches,
	)

	if *outPath != "" {
		data, err := json.MarshalIndent(res, "", "  ")
		if err != nil {
			logger.Error("loadgen: json", "err", err)
			os.Exit(1)
		}
		// 0o600 — требование gosec (G306): файл в общем /tmp читается только владельцем.
		if err := os.WriteFile(*outPath, data, 0o600); err != nil {
			logger.Error("loadgen: запись результата", "err", err)
			os.Exit(1)
		}
	}
}

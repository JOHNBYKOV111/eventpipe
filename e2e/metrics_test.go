// metrics_test.go — П24: e2e сходимость метрик с реальной нагрузкой.
//
// Real-only (правило 1): настоящий Kafka (TEST_KAFKA_BROKERS / дев-стенд
// :9092), настоящий Postgres (TEST_POSTGRES_DSN), настоящий Redis
// (TEST_REDIS_ADDR). Проверяется не «объект инкрементировал сам себя»,
// а факт: события реально опубликованы в Kafka и реально обработаны
// хранилищем — и /metrics это показывает.
//
// Обёртки метрик здесь — тестовые копии obs.go (dlqMetricsWriter,
// observeStoreBatchMetrics): обёртки живут в package main и из e2e не
// видны. Семантика идентична; если она разъедется с obs.go — расхождение
// будет видно по этому тесту.
package e2e

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/johnbykov1989/eventpipe/internal/config"
	"github.com/johnbykov1989/eventpipe/internal/consume"
	"github.com/johnbykov1989/eventpipe/internal/dedup"
	"github.com/johnbykov1989/eventpipe/internal/eventpipev1"
	"github.com/johnbykov1989/eventpipe/internal/ingest"
	"github.com/johnbykov1989/eventpipe/internal/obs"
	"github.com/johnbykov1989/eventpipe/internal/obs/health"
	"github.com/johnbykov1989/eventpipe/internal/obs/metrics"
	"github.com/johnbykov1989/eventpipe/internal/produce"
	"github.com/johnbykov1989/eventpipe/internal/retry"
	"github.com/johnbykov1989/eventpipe/internal/store"
	"github.com/johnbykov1989/eventpipe/internal/store/repo"
	"github.com/johnbykov1989/eventpipe/testkit"
)

func metricsBrokers(t *testing.T) []string {
	t.Helper()
	if env := os.Getenv("TEST_KAFKA_BROKERS"); env != "" {
		return strings.Split(env, ",")
	}
	return []string{"localhost:9092"}
}

func metricsPgDSN(t *testing.T) string {
	t.Helper()
	if env := os.Getenv("TEST_POSTGRES_DSN"); env != "" {
		return env
	}
	return "postgres://postgres:postgres@localhost:5432/eventpipe?sslmode=disable"
}

func metricsRedisAddr(t *testing.T) string {
	t.Helper()
	if env := os.Getenv("TEST_REDIS_ADDR"); env != "" {
		return env
	}
	return "localhost:6379"
}

// freeMetricsPort — свободный порт для obs-сервера в тесте.
func freeMetricsPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	_ = ln.Close()
	_, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)
	p, err := strconv.Atoi(port)
	require.NoError(t, err)
	return p
}

// TestMetricsIngest_Convergence — ingest-половина: реальная нагрузка
// (6 валидных событий через PublishBatch на реальный Kafka) → GET /metrics
// → сходимость: счётчик ровно N ok, latency-гистограмма насчитала 1
// публикацию группы, err пуст.
func TestMetricsIngest_Convergence(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	bs := metricsBrokers(t)
	run := strconv.FormatInt(time.Now().UnixNano(), 10)
	topic := "metrics-e2e-" + run

	testkit.CreateTopic(ctx, t, bs, topic, 6)

	cfg := config.Default()
	cfg.Kafka.Brokers = bs
	cfg.Kafka.Topic = topic
	cfg.Kafka.Partitions = 6

	producer, err := produce.NewProducer(cfg.Kafka)
	require.NoError(t, err)
	defer producer.Close()

	counter := metrics.NewIngested()
	lat := metrics.NewPublishLatency()
	svc := ingest.NewWithProducer(producer).WithMetrics(counter).WithLatency(lat)

	const n = 6
	events := make([]*eventpipev1.Event, 0, n)
	for i := 0; i < n; i++ {
		events = append(events, &eventpipev1.Event{
			Id:      fmt.Sprintf("e2e-metrics-%s-%d", run, i),
			Type:    "metrics.smoke",
			Payload: []byte(fmt.Sprintf(`{"n":%d}`, i)),
		})
	}
	resp, err := svc.PublishBatch(ctx, &eventpipev1.PublishBatchRequest{Events: events})
	require.NoError(t, err)
	for i, st := range resp.Statuses {
		require.True(t, st.Ok, "событие %d не опубликовано: %s", i, st.Error)
	}

	// Реальный obs-сервер на реальном порту: нагрузка → GET /metrics.
	port := freeMetricsPort(t)
	obsSrv := obs.NewServer(port, metrics.NewAggregate(counter, lat), health.NewHandler(producer, 0))
	obsCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	obsDone := make(chan error, 1)
	go func() { obsDone <- obsSrv.Run(obsCtx) }()
	defer func() { cancel(); <-obsDone }()

	require.Eventually(t, func() bool {
		resp2, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", port))
		if err != nil {
			return false
		}
		defer resp2.Body.Close()
		if resp2.StatusCode != http.StatusOK {
			return false
		}
		var b strings.Builder
		_, _ = io.Copy(&b, resp2.Body)
		body := b.String()
		return strings.Contains(body, `ep_ingested_total{status="ok"} 6`) &&
			strings.Contains(body, `ep_ingested_total{status="err"} 0`) &&
			strings.Contains(body, "ep_publish_latency_seconds_count 1")
	}, 10*time.Second, 100*time.Millisecond,
		"/metrics обязан показать ровно 6 ok-публикаций и 1 замер latency")
}

// Тестовые копии обёрток obs.go (package main из e2e не виден).
type dlqMetricsWriter struct {
	inner consume.DLQWriter
	c     *metrics.DLQCounter
}

func (w dlqMetricsWriter) Write(ctx context.Context, payload []byte, cause consume.DLQCause) error {
	err := w.inner.Write(ctx, payload, cause)
	if err == nil {
		w.c.Inc()
	}
	return err
}

// observeStoreBatchMetrics — тестовая копия observeStoreBatch из obs.go:
// consume.Handler — тип-функция, обёртка — замыкание.
func observeStoreBatchMetrics(h *metrics.StoreBatchSize, inner consume.Handler) consume.Handler {
	return func(ctx context.Context, events []consume.Consumed) error {
		h.Observe(float64(len(events)))
		return inner(ctx, events)
	}
}

// TestMetricsConsume_Convergence — consumer-половина: реальный конвейер
// publish → consume → Postgres с метриками-обёртками; сходимость:
//   - dedup acquired == N, store_batch_size sum == N (все обработаны);
//   - после Close (CommitOnClose) lag группы = 0 (end − committed);
//   - /metrics показывает ep_dlq_total 0 (без poison-записей).
func TestMetricsConsume_Convergence(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	bs := metricsBrokers(t)
	run := strconv.FormatInt(time.Now().UnixNano(), 10)
	topic := "metrics-cons-" + run
	dlqTopic := "metrics-cons-dlq-" + run
	group := "metrics-cons-grp-" + run

	testkit.CreateTopic(ctx, t, bs, topic, 6)
	testkit.CreateTopic(ctx, t, bs, dlqTopic, 1)

	// Postgres: миграции до первой записи (П10), реальный пул.
	dsn := metricsPgDSN(t)
	require.NoError(t, store.MigrateUp(dsn))
	pool, err := store.NewPool(ctx, dsn, 2)
	require.NoError(t, err)
	defer pool.Close()

	// Публикация N событий через ingest-сервис — реальный путь ingestd.
	cfg := config.Default()
	cfg.Kafka.Brokers = bs
	cfg.Kafka.Topic = topic
	cfg.Kafka.Partitions = 6

	producer, err := produce.NewProducer(cfg.Kafka)
	require.NoError(t, err)
	defer producer.Close()
	svc := ingest.NewWithProducer(producer)

	const n = 6
	events := make([]*eventpipev1.Event, 0, n)
	for i := 0; i < n; i++ {
		events = append(events, &eventpipev1.Event{
			Id:      fmt.Sprintf("e2e-cons-%s-%d", run, i),
			Type:    "metrics.smoke",
			Payload: []byte(fmt.Sprintf(`{"n":%d}`, i)),
		})
	}
	pubResp, err := svc.PublishBatch(ctx, &eventpipev1.PublishBatchRequest{Events: events})
	require.NoError(t, err)
	for i, st := range pubResp.Statuses {
		require.True(t, st.Ok, "событие %d не опубликовано: %s", i, st.Error)
	}

	// Wiring consumerd-половины — как в main.go.
	dlqClient, err := kgo.NewClient(kgo.SeedBrokers(bs...))
	require.NoError(t, err)
	defer dlqClient.Close()
	dlqWriter, err := produce.NewDLQWriter(dlqClient, dlqTopic)
	require.NoError(t, err)

	dlqCounter := metrics.NewDLQ()
	storeBatch := metrics.NewStoreBatchSize()
	dedupMetrics := metrics.NewDedup()

	rdb := redis.NewClient(&redis.Options{
		Addr:         metricsRedisAddr(t),
		DialTimeout:  3 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
	})
	defer func() { _ = rdb.Close() }()

	poisonQ, pqErr := consume.NewPoisonQueue(1, dlqMetricsWriter{inner: dlqWriter, c: dlqCounter})
	require.NoError(t, pqErr)

	consumer, err := consume.New(consume.Options{
		Brokers: bs,
		Topic:   topic,
		GroupID: group,
		Handler: observeStoreBatchMetrics(storeBatch,
			consume.NewDedupFilter(
				dedup.NewClient(rdb, time.Hour),
				dedupMetrics,
				consume.NewStoreHandler(repo.NewBatcher(pool)),
			),
		),
		Poison:          poisonQ,
		PoisonRetry:     retry.NewPolicy(3, 100*time.Millisecond, 1*time.Second, 0.2),
		CommitInterval:  500 * time.Millisecond,
		CommitOnClose:   true,
		ShutdownTimeout: 10 * time.Second,
	})
	require.NoError(t, err)

	cctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- consumer.Run(cctx) }()

	// Сходимость обработки: все N событий прошли дедуп и уехали в хранилище.
	require.Eventually(t, func() bool {
		acquired, _, failOpen := dedupMetrics.Snapshot()
		_, sbSum, _ := storeBatch.Snapshot()
		return acquired == n && failOpen == 0 && sbSum == n
	}, 30*time.Second, 200*time.Millisecond,
		"все %d событий обязаны пройти дедуп и хранилище", n)

	// Единый /metrics (реальный HTTP-порт): серии consumerd на месте.
	port := freeMetricsPort(t)
	obsSrv := obs.NewServer(port, metrics.NewAggregate(dedupMetrics, dlqCounter, storeBatch), nil)
	obsCtx, obsCancel := context.WithCancel(context.Background())
	obsDone := make(chan error, 1)
	go func() { obsDone <- obsSrv.Run(obsCtx) }()
	defer func() { obsCancel(); <-obsDone }()

	// Ждём готовности сервера: race condition между Run и первым GET.
	require.Eventually(t, func() bool {
		resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", port))
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 5*time.Second, 50*time.Millisecond, "obs-сервер не поднялся на порту %d", port)

	resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", port))
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var b strings.Builder
	_, _ = io.Copy(&b, resp.Body)
	body := b.String()
	require.Contains(t, body, "ep_dlq_total 0")
	require.Contains(t, body, `ep_dedup_total{result="acquired"} 6`)
	require.Contains(t, body, "ep_store_batch_size_count")
	require.Contains(t, body, "ep_store_batch_size_sum 6")

	// Чистая остановка: финальный коммит (CommitOnClose).
	cancel()
	if err := <-runDone; err != nil && cctx.Err() == nil {
		t.Fatalf("consumer.Run: %v", err)
	}
	require.NoError(t, consumer.Close(context.Background()))

	// Сходимость lag: после коммита группа догнала конец топика.
	adm := kadm.NewClient(dlqClient)
	ends, err := adm.ListEndOffsets(ctx, topic)
	require.NoError(t, err)
	offs, ferr := adm.FetchOffsets(ctx, group)
	require.NoError(t, ferr)

	endOf := map[int32]int64{}
	for topicName, ps := range ends {
		for part, o := range ps {
			if o.Err != nil {
				continue
			}
			if topicName == topic {
				endOf[part] = o.Offset
			}
		}
	}
	committedOf := map[int32]int64{}
	if cs, ok := offs[topic]; ok {
		for part, c := range cs {
			if c.Err != nil {
				continue
			}
			committedOf[part] = c.At
		}
	}
	lag := int64(0)
	for part, end := range endOf {
		if co, ok := committedOf[part]; ok {
			if d := end - co; d > 0 {
				lag += d
			}
		}
	}
	require.Zero(t, lag, "после CommitOnClose lag группы обязан сойтись в 0")
}

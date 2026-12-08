package e2e

// П25: сквозной трейс на реальном стеке — publish → consume → store.
// Нагрузка: реальная публикация батча в Kafka; потребление — реальный
// консюмер в группу; хранилище — реальный Postgres; экспорт — реальный
// Jaeger (all-in-one, OTLP/HTTP 4318 из docker-compose.yml).
// Проверка: polling Jaeger API → найден трейс, содержащий все три
// спана (produce.Publish, consume.batch, store.batch) — спаны связаны
// в один traceID через traceparent в Kafka-headers.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/johnbykov1989/eventpipe/internal/config"
	"github.com/johnbykov1989/eventpipe/internal/consume"
	"github.com/johnbykov1989/eventpipe/internal/eventpipev1"
	"github.com/johnbykov1989/eventpipe/internal/ingest"
	"github.com/johnbykov1989/eventpipe/internal/obs/tracing"
	"github.com/johnbykov1989/eventpipe/internal/produce"
	"github.com/johnbykov1989/eventpipe/internal/store"
	"github.com/johnbykov1989/eventpipe/internal/store/repo"
	"github.com/johnbykov1989/eventpipe/testkit"
)

const traceServiceName = "eventpipe-e2e"

func traceJaegerURL() string {
	if v := os.Getenv("TEST_JAEGER_URL"); v != "" {
		return v
	}
	return "http://127.0.0.1:16686"
}

type jaegerSpan struct {
	OperationName string `json:"operationName"`
}

type jaegerTrace struct {
	TraceID string       `json:"traceID"`
	Spans   []jaegerSpan `json:"spans"`
}

type jaegerResponse struct {
	Data []jaegerTrace `json:"data"`
}

// traceStoreHandlerE2E — копия обёртки из cmd/consumerd (package main
// из e2e не виден, тот же приём, что и у обёрток metrics-теста):
// спан store.batch с атрибутами event_id.
func traceStoreHandlerE2E(inner consume.Handler, stored *atomic.Int64) consume.Handler {
	tracer := otel.Tracer("eventpipe/consumerd")
	return func(ctx context.Context, events []consume.Consumed) error {
		ids := make([]string, 0, len(events))
		for _, e := range events {
			if e.Event != nil {
				ids = append(ids, e.Event.Id)
			}
		}
		ctx, span := tracer.Start(ctx, "store.batch",
			trace.WithAttributes(
				attribute.Int("events.count", len(events)),
				attribute.StringSlice("event.ids", ids),
			))
		defer span.End()

		if err := inner(ctx, events); err != nil {
			span.SetStatus(codes.Error, err.Error())
			return err
		}
		stored.Add(int64(len(events)))
		return nil
	}
}

// TestTraceConvergence — реальная нагрузка → экспорт в реальный Jaeger →
// сквозной трейс найден, три спана связаны.
func TestTraceConvergence(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	bs := metricsBrokers(t)
	run := strconv.FormatInt(time.Now().UnixNano(), 10)
	topic := "trace-e2e-" + run

	testkit.CreateTopic(ctx, t, bs, topic, 6)

	// Провайдер один на процесс: спаны публикации и потребления несут
	// один resource (eventpipe-e2e) — Jaeger API ищет по имени сервиса.
	tp, err := tracing.Setup(ctx, traceServiceName, "v1")
	require.NoError(t, err)

	dsn := metricsPgDSN(t)
	require.NoError(t, store.MigrateUp(dsn))
	pool, err := store.NewPool(ctx, dsn, 2)
	require.NoError(t, err)

	cfg := config.Default()
	cfg.Kafka.Brokers = bs
	cfg.Kafka.Topic = topic
	cfg.Kafka.Partitions = 6

	producer, err := produce.NewProducer(cfg.Kafka)
	require.NoError(t, err)
	defer producer.Close()

	svc := ingest.NewWithProducer(producer)

	const n = 1
	events := make([]*eventpipev1.Event, 0, n)
	for i := 0; i < n; i++ {
		events = append(events, &eventpipev1.Event{
			Id:      fmt.Sprintf("e2e-trace-%s-%d", run, i),
			Type:    "trace.smoke",
			Payload: []byte(fmt.Sprintf(`{"n":%d}`, i)),
		})
	}
	resp, err := svc.PublishBatch(ctx, &eventpipev1.PublishBatchRequest{Events: events})
	require.NoError(t, err)
	for i, st := range resp.Statuses {
		require.True(t, st.Ok, "событие %d не опубликовано: %s", i, st.Error)
	}

	var stored atomic.Int64
	consumer, err := consume.New(consume.Options{
		Brokers: bs,
		Topic:   topic,
		GroupID: "trace-e2e-" + run,
		Handler: traceStoreHandlerE2E(consume.NewStoreHandler(repo.NewBatcher(pool)), &stored),
		// DedupFilter вне трейс-теста: тест публикует без дублей,
		// повторных доставок по построению нет (CommitOnClose).
		CommitOnClose: true,
	})
	require.NoError(t, err)

	runCtx, runCancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- consumer.Run(runCtx) }()

	// Реальный конвейер: батч дошёл до Postgres → все спаны созданы.
	require.Eventually(t, func() bool { return stored.Load() == n },
		30*time.Second, 200*time.Millisecond,
		"событие не дошло до хранилища")

	runCancel()
	runErr := <-runDone
	require.NoError(t, runErr)
	require.NoError(t, consumer.Close(ctx))
	pool.Close()

	// Flush экспортёра: гарантия, что спаны в Jaeger до polling.
	shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, tracing.Shutdown(shCtx, tp))

	jaegerURL := traceJaegerURL()
	find := func() string {
		httpResp, err := http.Get(fmt.Sprintf("%s/api/traces?service=%s&limit=100&lookback=1h", jaegerURL, traceServiceName))
		if err != nil {
			return ""
		}
		defer httpResp.Body.Close()
		if httpResp.StatusCode != http.StatusOK {
			return ""
		}
		body, err := io.ReadAll(httpResp.Body)
		if err != nil {
			return ""
		}
		var parsed jaegerResponse
		if err := json.Unmarshal(body, &parsed); err != nil {
			return ""
		}
		for _, tr := range parsed.Data {
			ops := make(map[string]bool, len(tr.Spans))
			for _, s := range tr.Spans {
				ops[s.OperationName] = true
			}
			if ops["produce.Publish"] && ops["consume.batch"] && ops["store.batch"] {
				return tr.TraceID
			}
		}
		return ""
	}

	var traceID string
	require.Eventually(t, func() bool {
		traceID = find()
		return traceID != ""
	}, 40*time.Second, 500*time.Millisecond,
		"сквозной трейс (produce.Publish + consume.batch + store.batch) не найден в Jaeger")
	require.NotEmpty(t, traceID)
}

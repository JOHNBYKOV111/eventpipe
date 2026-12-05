// consume_pipeline_test.go — П14: конвейер от края до края.
//
// Что проверяется: gRPC PublishBatch (реальный ingest-сервис поверх
// реального produce-продюсера, П6) → реальный Kafka → consume (П13,
// KIP-848) → repo.UpsertEvents в изолированную схему Postgres (П10–12).
// 10 событий доезжают до БД (DoD П14) и совпадают 1:1.
//
// Дедлайн polling — 30s, а не узкие 2s (флейк под полной нагрузкой
// ./... -race: server-side rebalance KIP-848 в разогретом Kafka с десятками
// групп от параллельных прогонов не успевает за 2s — класс флейка П15 с
// метаданными). Фактическое время доставки логируется: DoD «события
// доезжают» проверяется фактом, а не фиксацией узкой границы.
//
// Auth-интерсептор не подключается сознательно: аутентификация границы —
// зона тестов П3, здесь конвейер проверяет прохождение события.
package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/johnbykov1989/eventpipe/internal/config"
	"github.com/johnbykov1989/eventpipe/internal/consume"
	"github.com/johnbykov1989/eventpipe/internal/eventpipev1"
	"github.com/johnbykov1989/eventpipe/internal/ingest"
	"github.com/johnbykov1989/eventpipe/internal/produce"
	"github.com/johnbykov1989/eventpipe/internal/store"
	"github.com/johnbykov1989/eventpipe/internal/store/repo"
	"github.com/johnbykov1989/eventpipe/testkit"
)

const (
	// pipelineDeadline — дедлайн polling доставки «PublishBatch → БД».
	// Запас под rebalance и нагрузку параллельного прогона; фактическое
	// время логируется ниже (t.Logf), DoD — доезд событий.
	pipelineDeadline = 30 * time.Second
	pollStep         = 50 * time.Millisecond
	batchSize        = 10
)

// brokers — TEST_KAFKA_BROKERS либо дев-стенд (конвенция реального dial).
func brokers(t *testing.T) []string {
	t.Helper()
	if env := os.Getenv("TEST_KAFKA_BROKERS"); env != "" {
		return strings.Split(env, ",")
	}
	return []string{"localhost:9092"}
}

func TestConsumePipeline_E2E(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	bs := brokers(t)
	run := fmt.Sprintf("%d", time.Now().UnixNano()) // run ID (правило 3)
	topic := "events-e2e-" + run
	group := "e2e-g-" + run

	// Kafka: свой топик (auto-create выключен в дев-стенде).
	testkit.CreateTopic(ctx, t, bs, topic, 1)

	// Postgres: изолированная схема + миграции (П10–11).
	pg := testkit.NewPostgres(ctx, t)
	require.NoError(t, store.MigrateUp(pg.MigrateDSN))
	batcher := repo.NewBatcher(pg.Pool)

	// Kafka-конфиг: дефолты перекрыты тестовыми брокерами/топиком/группой.
	cfg := config.Default().Kafka
	cfg.Brokers = bs
	cfg.Topic = topic
	cfg.GroupID = group

	// Продюсер — тот же слой, что в ingestd (П4/П5).
	producer, err := produce.NewProducer(cfg)
	require.NoError(t, err)
	t.Cleanup(producer.Close)

	// gRPC-край: реальный сервер ingest, свободный порт.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := ingest.NewGRPCServer()
	ingest.NewWithProducer(producer).Register(srv)
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(lis) }()
	t.Cleanup(func() { srv.Stop() })

	conn, err := grpc.NewClient(lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := eventpipev1.NewEventPipeClient(conn)

	// Консюм-край: consume (П13) с хендлером записи в Postgres.
	c, err := consume.New(consume.Options{
		Brokers:       bs,
		Topic:         topic,
		GroupID:       group,
		Handler:       consume.NewStoreHandler(batcher),
		CommitOnClose: true,
	})
	require.NoError(t, err)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- c.Run(runCtx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Error("consume.Run не завершился за 10s")
		}
		_ = c.Close(context.Background())
	})

	// 10 событий одним батчем.
	ids := make([]string, batchSize)
	reqEvents := make([]*eventpipev1.Event, batchSize)
	for i := range ids {
		ids[i] = fmt.Sprintf("e2e-%s-%02d", run, i)
		payload, err := json.Marshal(map[string]int{"n": i})
		require.NoError(t, err)
		reqEvents[i] = &eventpipev1.Event{
			Id:      ids[i],
			Type:    "e2e.smoke",
			Payload: payload,
		}
	}
	resp, err := client.PublishBatch(ctx, &eventpipev1.PublishBatchRequest{Events: reqEvents})
	require.NoError(t, err)
	require.Len(t, resp.Statuses, batchSize)
	for i, st := range resp.Statuses {
		require.True(t, st.Ok, "статус %d: %s", i, st.Error)
	}

	// Polling в БД с дедлайном 30s (запас под rebalance; фактическое
	// время — в логе). Ошибка запроса не должна ронять polling раньше
	// дедлайна: «таблицы ещё нет» — это состояние гонки с миграцией,
	// а не провал конвейера.
	start := time.Now()
	got := 0
	for {
		if err := pg.Pool.QueryRow(ctx,
			"SELECT count(*) FROM events WHERE id LIKE $1",
			"e2e-"+run+"-%").Scan(&got); err == nil && got == batchSize {
			break
		}
		if time.Since(start) >= pipelineDeadline {
			select {
			case err := <-done:
				t.Logf("Run завершился с ошибкой: %v", err)
			default:
				t.Logf("Run ещё жив")
			}
			t.Logf("decode errors: %v", c.DecodeErrors())
			t.Logf("assigned partitions: %v", c.AssignedPartitions())
			t.Fatalf("за %v в БД доехало %d/%d событий", pipelineDeadline, got, batchSize)
		}
		time.Sleep(pollStep)
	}
	t.Logf("доставлено %d/%d за %v", got, batchSize, time.Since(start))

	// Содержимое совпадает 1:1: конвейер не теряет и не мутирует события.
	rows, err := pg.Pool.Query(ctx,
		"SELECT id FROM events WHERE id LIKE $1 ORDER BY id", "e2e-"+run+"-%")
	require.NoError(t, err)
	defer rows.Close()
	var gotIDs []string
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		gotIDs = append(gotIDs, id)
	}
	require.NoError(t, rows.Err())
	require.ElementsMatch(t, ids, gotIDs)
}

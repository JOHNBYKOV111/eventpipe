// partition_restart_test.go — П15: два свойства конвейера на end-to-end.
//
//  1. Партиционирование по source: события одного source целиком в одной
//     партиции (same key → same partition; produce кладёт source ключом).
//     Публикация — через реальный gRPC-край ingest (тот же путь, что у
//     клиентов П3), чтение — напрямую kgo без группы.
//
//  2. Рестарт консьюмера между публикациями: консюмер №1 съедает первую
//     порцию и останавливается чисто (Cancel → Run → Close = финальный
//     коммит офсетов); публикуется вторая порция; консюмер №2 (та же
//     группа) добирает её. В БД в сумме ровно обе порции 1:1 — семантика
//     «после коммита — одна» на реальном перезапуске, без потерь.
//
// Real-only: реальный Kafka, Postgres, gRPC, produce/consume — без моков.
package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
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
	// restartDeadline — дедлайн ожидания порции в БД при рестарте: живой
	// край, но новая групповая сессия и ребаланс — шире, чем 2s П14.
	restartDeadline = 10 * time.Second
	// pollingStep — пауза между опросами (имя отличное от pollStep в
	// consume_pipeline_test.go: константа пакета одна, имя не занято).
	pollingStep = 50 * time.Millisecond
	// perSource — событий на source в тесте партиционирования.
	perSource = 4
	// restSourceType — source событий в тесте рестарта.
	restSourceType = "restart.test"
)

// publishBatch — публикация n событий одного source через реальный
// gRPC-край. Возвращает id (prefix-run-NN) для сверки 1:1.
func publishBatch(t *testing.T, client eventpipev1.EventPipeClient, run, prefix, src string, n int) []string {
	t.Helper()
	events := make([]*eventpipev1.Event, n)
	ids := make([]string, n)
	for i := range events {
		ids[i] = fmt.Sprintf("%s-%s-%02d", prefix, run, i)
		payload, err := json.Marshal(map[string]int{"n": i})
		require.NoError(t, err)
		events[i] = &eventpipev1.Event{
			Id:      ids[i],
			Type:    src,
			Payload: payload,
		}
	}
	resp, err := client.PublishBatch(context.Background(), &eventpipev1.PublishBatchRequest{Events: events})
	require.NoError(t, err)
	require.Len(t, resp.Statuses, n)
	for i, st := range resp.Statuses {
		require.True(t, st.Ok, "статус %d: %s", i, st.Error)
	}
	return ids
}

// waitCount — polling count(*) с дедлайном (правило 6). like — готовый
// LIKE-паттерн (совпадает с реальным форматом id).
func waitCount(t *testing.T, ctx context.Context, pg *testkit.Postgres, like string, want int, d time.Duration, label string) {
	t.Helper()
	start := time.Now()
	got := 0
	for {
		require.NoError(t, pg.Pool.QueryRow(ctx,
			"SELECT count(*) FROM events WHERE id LIKE $1", like).Scan(&got))
		if got == want {
			return
		}
		if time.Since(start) >= d {
			t.Fatalf("%s: за %v в БД %d/%d событий (like %s)", label, d, got, want, like)
		}
		time.Sleep(pollingStep)
	}
}

// selectIDs — id по LIKE-паттерну из БД, для сверки 1:1.
func selectIDs(t *testing.T, ctx context.Context, pg *testkit.Postgres, like string) []string {
	t.Helper()
	rows, err := pg.Pool.Query(ctx,
		"SELECT id FROM events WHERE id LIKE $1 ORDER BY id", like)
	require.NoError(t, err)
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	require.NoError(t, rows.Err())
	return ids
}

// TestPipeline_PartitionsBySource — свойство 1: события одного source
// целиком в одной партиции; три разных source дают больше одной партиции.
func TestPipeline_PartitionsBySource(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	bs := brokers(t)
	run := fmt.Sprintf("%d", time.Now().UnixNano())
	topic := "events-part-" + run
	testkit.CreateTopic(ctx, t, bs, topic, 6)

	cfg := config.Default().Kafka
	cfg.Brokers = bs
	cfg.Topic = topic
	producer, err := produce.NewProducer(cfg)
	require.NoError(t, err)
	t.Cleanup(producer.Close)

	// gRPC-край: публикация идёт тем же путём, что и у реальных клиентов.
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

	sources := []string{"part.alpha", "part.beta", "part.gamma"}
	for _, src := range sources {
		publishBatch(t, client, run, "part", src, perSource)
	}

	// Чтение топика напрямую (без группы), с начала топика.
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(bs...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	require.NoError(t, err)
	defer cl.Close()

	bySource := map[string]map[int]bool{}
	want := len(sources) * perSource
	total := 0
	deadline := time.Now().Add(restartDeadline)
	for total < want {
		fetches := cl.PollRecords(ctx, 256)
		fetches.EachError(func(top string, part int32, err error) {
			require.NoError(t, err, "fetch %s[%d]", top, part)
		})
		fetches.EachRecord(func(r *kgo.Record) {
			var wire struct {
				ID   string `json:"id"`
				Type string `json:"type"`
			}
			require.NoError(t, json.Unmarshal(r.Value, &wire))
			parts := bySource[wire.Type]
			if parts == nil {
				parts = map[int]bool{}
				bySource[wire.Type] = parts
			}
			parts[int(r.Partition)] = true
			total++
		})
		if total < want {
			if time.Now().After(deadline) {
				t.Fatalf("за %v прочитано %d/%d записей", restartDeadline, total, want)
			}
			time.Sleep(pollingStep)
		}
	}
	require.Len(t, bySource, len(sources), "не все source дошли на провод")

	// Свойство 1: каждый source — целиком в одной партиции.
	for _, src := range sources {
		require.Len(t, bySource[src], 1,
			"source %s разлетелся по партициям %v", src, bySource[src])
	}

	// Свойство 2 (следствие ключа): три разных source — не всё в одной
	// партиции. Хэш детерминирован, так что при реальной коллизии всех
	// ключей тест упадёт постоянно — это сигнал на партиционер, а не flake.
	used := map[int]bool{}
	for _, parts := range bySource {
		for p := range parts {
			used[p] = true
		}
	}
	require.Greater(t, len(used), 1, "все source в одной партиции: %v", used)
}

// TestPipeline_RestartConsumer — свойство 2: рестарт консьюмера между
// публикациями; вторая порция добирается, ничего не теряется и не
// дублируется.
func TestPipeline_RestartConsumer(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	bs := brokers(t)
	run := fmt.Sprintf("%d", time.Now().UnixNano())
	topic := "events-rst-" + run
	group := "e2e-g-rst-" + run
	testkit.CreateTopic(ctx, t, bs, topic, 1)

	pg := testkit.NewPostgres(ctx, t)
	require.NoError(t, store.MigrateUp(pg.MigrateDSN))
	batcher := repo.NewBatcher(pg.Pool)

	cfg := config.Default().Kafka
	cfg.Brokers = bs
	cfg.Topic = topic
	cfg.GroupID = group
	producer, err := produce.NewProducer(cfg)
	require.NoError(t, err)
	t.Cleanup(producer.Close)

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

	// --- Порция 1: консюмер №1 стартует и съедает её полностью ---
	c1, err := consume.New(consume.Options{
		Brokers:       bs,
		Topic:         topic,
		GroupID:       group,
		Handler:       consume.NewStoreHandler(batcher),
		CommitOnClose: true,
	})
	require.NoError(t, err)
	runCtx1, cancel1 := context.WithCancel(ctx)
	done1 := make(chan error, 1)
	go func() { done1 <- c1.Run(runCtx1) }()

	ids1 := publishBatch(t, client, run, "round1", restSourceType, batchSize)
	waitCount(t, ctx, pg, fmt.Sprintf("round1-%s-%%", run), batchSize, restartDeadline, "round1")

	// Чистая остановка №1: отмена → Run возвращает nil → Close (финальный
	// коммит офсетов — семантика «после коммита — одна»).
	cancel1()
	select {
	case err := <-done1:
		require.NoError(t, err)
	case <-time.After(restartDeadline):
		t.Fatalf("consume.Run №1 не завершился за %v", restartDeadline)
	}
	require.NoError(t, c1.Close(context.Background()))

	// --- Порция 2 публикуется, пока консюмера нет ---
	ids2 := publishBatch(t, client, run, "round2", restSourceType, batchSize)

	// --- Рестарт №2: та же группа, добирает вторую порцию ---
	c2, err := consume.New(consume.Options{
		Brokers:       bs,
		Topic:         topic,
		GroupID:       group,
		Handler:       consume.NewStoreHandler(batcher),
		CommitOnClose: true,
	})
	require.NoError(t, err)
	runCtx2, cancel2 := context.WithCancel(ctx)
	done2 := make(chan error, 1)
	go func() { done2 <- c2.Run(runCtx2) }()

	waitCount(t, ctx, pg, "round%", 2*batchSize, restartDeadline, "round2")

	// Содержимое 1:1 без дублей: обе порции, ничего не потеряно.
	wantIDs := append(append([]string{}, ids1...), ids2...)
	gotIDs := selectIDs(t, ctx, pg, "round%")
	require.ElementsMatch(t, wantIDs, gotIDs)

	cancel2()
	select {
	case err := <-done2:
		require.NoError(t, err)
	case <-time.After(restartDeadline):
		t.Fatalf("consume.Run №2 не завершился за %v", restartDeadline)
	}
	require.NoError(t, c2.Close(context.Background()))
}

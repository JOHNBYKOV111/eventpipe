// kafka_reconnect_test.go — П23: Kafka переподключился между батчами
// (toxiproxy).
//
// Сценарий (реальные Kafka + Postgres + toxiproxy, real-only):
//  1. И продюсер (produce), и консюмер (consume) работают через один
//     toxiproxy-вход на брокер — cut рвёт реальный сетевой путь обоим.
//  2. Батч 1 публикуется и обрабатывается до разрыва (waitCount —
//     значит consume-соединение живо и коммитнуло порцию).
//  3. Между батчами — Cut: полный разрыв входа прокси (не симуляция:
//     клиенты получают реальный dial refused / сброс соединений).
//  4. Restore: клиенты устанавливают соединения заново (reconnect).
//  5. Батч 2 публикуется поверх восстановленного пути и доезжает.
//
// Инварианты:
//   - no loss/no dup: обе порции в БД 1:1 (ElementsMatch);
//   - порядок в партиции: все офсеты батча 1 строго раньше батча 2;
//   - consume переживает разрыв: Run жив, после reconnect добирает
//     вторую порцию (rebalance/фетч-ретраи внутри kgo).
//
// Окружение: тест требует host-запуск с фиксированным портом прокси —
// EVENTPIPE_TOXI_PORT (порт, замапленный наружу compose-стенда) и
// TEST_TOXI_TARGET (адрес брокера изнутри сети toxiproxy, например
// kafka:9092). Без EVENTPIPE_TOXI_PORT тест не применим с хоста:
// случайный порт прокси наружу не пробрасывается — fail-fast с
// понятной ошибкой вместо загадочного dial-сбоя.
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

// reconnectSourceType — source событий reconnect-теста (имя отличное
// от restSourceType: константа пакета одна).
const reconnectSourceType = "reconnect.test"

// TestPipeline_KafkaReconnect_BetweenBatches — канонический сценарий П23.
func TestPipeline_KafkaReconnect_BetweenBatches(t *testing.T) {
	t.Parallel()

	if os.Getenv("EVENTPIPE_TOXI_PORT") == "" {
		t.Skip("EVENTPIPE_TOXI_PORT не задан: тест требует host-запуск с фиксированным " +
			"портом прокси (случайный порт toxiproxy наружу не пробрасывается). " +
			"Пример: EVENTPIPE_TOXI_PORT=19092 TEST_TOXI_TARGET=kafka:9092 " +
			"TEST_KAFKA_BROKERS=localhost:19092 EVENTPIPE_TOXIPROXY_ADDR=http://localhost:8475")
	}

	ctx := context.Background()
	bs := brokers(t)
	run := fmt.Sprintf("%d", time.Now().UnixNano())
	topic := "events-reconn-" + run
	group := "e2e-g-reconn-" + run

	pg := testkit.NewPostgres(ctx, t)
	require.NoError(t, store.MigrateUp(pg.MigrateDSN))
	batcher := repo.NewBatcher(pg.Pool)

	// Туннель создаётся ПЕРВЫМ: CreateTopic и все клиенты идут через
	// тот же замапленный порт, что и позже разрываемый. Порядок не
	// взаимозаменяем: CreateTopic по адресу прокси до его существования
	// даёт «broker closed connection immediately» на пустом порту.
	toxi := testkit.NewToxi(t)
	target := bs[0] // дефолт: прямой адрес брокера (host-запуск)
	if env := os.Getenv("TEST_TOXI_TARGET"); env != "" {
		target = env // в docker-сети toxiproxy брокер — имя сервиса
	}
	proxy, proxyAddr := toxi.KafkaProxy(t, target)

	// Kafka: свой топик через туннель (auto-create выключен).
	testkit.CreateTopic(ctx, t, bs, topic, 1)

	cfg := config.Default().Kafka
	cfg.Brokers = []string{proxyAddr}
	cfg.Topic = topic
	cfg.GroupID = group
	producer, err := produce.NewProducer(cfg)
	require.NoError(t, err)
	t.Cleanup(producer.Close)

	// gRPC-край: локальный (не за прокси) — разрыв проверяется именно
	// между Kafka-клиентами и брокером.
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

	// Консюм-край через тот же туннель.
	c, err := consume.New(consume.Options{
		Brokers:       []string{proxyAddr},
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

	// Этап 1: батч 1 до разрыва — опубликован и обработан до БД.
	ids1 := publishBatch(t, client, run, "cut1", reconnectSourceType, batchSize)
	waitCount(t, ctx, pg, fmt.Sprintf("cut1-%s-%%", run), batchSize, pipelineDeadline, "cut1")

	// Этап 2: разрыв МЕЖДУ батчами — реальный сетевой отказ, не симуляция.
	toxi.Cut(t, proxy)

	// Этап 3: восстановление туннеля — реальный reconnect клиентов.
	toxi.Restore(t, proxy)

	// Этап 4: батч 2 поверх восстановленного пути: ProduceSync
	// переподключается между батчами и доставляет.
	ids2 := publishBatch(t, client, run, "cut2", reconnectSourceType, batchSize)

	// Этап 5: consume пережил разрыв — добирает вторую порцию в БД.
	waitCount(t, ctx, pg, fmt.Sprintf("cut2-%s-%%", run), batchSize, pipelineDeadline, "cut2")

	// Инвариант no loss/no dup: обе порции 1:1.
	wantIDs := append(append([]string{}, ids1...), ids2...)
	gotIDs := selectIDs(t, ctx, pg, fmt.Sprintf("cut%%-%s-%%", run))
	require.ElementsMatch(t, wantIDs, gotIDs,
		"конвейер после reconnect: ничего не потеряно и не задублировано")

	// Инвариант порядка в партиции: батч 1 целиком раньше батча 2.
	// Чтение напрямую (не через прокси — чтение не обязано проходить
	// туннель), без группы, с начала топика.
	type pos struct {
		part int32
		off  int64
	}
	posByID := map[string]pos{}
	deadline := time.Now().Add(restartDeadline)
	need := len(wantIDs)
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(bs...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	require.NoError(t, err)
	defer cl.Close()

	for len(posByID) < need {
		fetches := cl.PollRecords(ctx, 256)
		fetches.EachError(func(top string, part int32, err error) {
			require.NoError(t, err, "fetch %s[%d]", top, part)
		})
		fetches.EachRecord(func(r *kgo.Record) {
			var wire struct {
				ID string `json:"id"`
			}
			require.NoError(t, json.Unmarshal(r.Value, &wire))
			posByID[wire.ID] = pos{part: r.Partition, off: r.Offset}
		})
		if len(posByID) < need {
			if time.Now().After(deadline) {
				t.Fatalf("за %v прочитано %d/%d записей с брокера",
					restartDeadline, len(posByID), need)
			}
			time.Sleep(pollingStep)
		}
	}

	onePart := map[int32]bool{}
	for _, p := range posByID {
		onePart[p.part] = true
	}
	require.Len(t, onePart, 1,
		"события разлетелись по партициям %v (топик создавался с 1 партицией)", onePart)

	var maxCut1, minCut2 int64 = -1, -1
	for id, p := range posByID {
		switch {
		case strings.HasPrefix(id, "cut1-"):
			if maxCut1 < 0 || p.off > maxCut1 {
				maxCut1 = p.off
			}
		case strings.HasPrefix(id, "cut2-"):
			if minCut2 < 0 || p.off < minCut2 {
				minCut2 = p.off
			}
		}
	}
	require.Greater(t, minCut2, maxCut1,
		"порядок в партиции: офсеты батча 2 (%d) должны быть строго позже батча 1 (%d)",
		minCut2, maxCut1)
}

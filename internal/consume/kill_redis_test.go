// kill_redis_test.go — П17: дедуп в конвейере с убитым Redis.
//
// Сценарий (реальный Kafka + Postgres + Redis за туннелем):
//  1. Событие id=X доходит до БД (обычный путь: acquired → upsert).
//  2. Redis «умирает»: Kill() рвёт листенер и активные соединения —
//     живой redis-клиент получает реальный сетевой отказ (dial refused /
//     io.EOF), не мок.
//  3. Публикуем дубликат того же id=X: consume не блокируется —
//     fail-open отправляет событие в Postgres, уникальный индекс
//     (source,id) гарантирует ровно одну строку; метрика деградации
//     ep_dedup_failures_total растёт.
//  4. Redis «возвращается» (Reopen на том же адресе): повторный
//     дубликат снова проходит через Acquire (duplicate, если ключ жив,
//     или acquired, если TTL истёк) — и в БД по-прежнему одна строка.
//
// Инвариант «в БД ровно одна строка X» проверяется на каждом этапе.
package consume_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/johnbykov1989/eventpipe/internal/consume"
	"github.com/johnbykov1989/eventpipe/internal/dedup"
	"github.com/johnbykov1989/eventpipe/internal/obs/metrics"
	"github.com/johnbykov1989/eventpipe/internal/store"
	"github.com/johnbykov1989/eventpipe/internal/store/repo"
	"github.com/johnbykov1989/eventpipe/testkit"
)

// killTTL — TTL дедупа в kill-тесте: должен пережить все этапы
// (включая дедлайны polling), чтобы последний дубликат видел живой
// ключ; даже при истечении инвариант «одна строка» не ломается —
// его держит уникальный индекс, а не Redis.
const killTTL = 10 * time.Second

// publishWithID публикует одну запись реальным продюсером kgo с ЯВНЫМ id:
// для дубликатов id должен повторяться точно (это и есть тест).
func publishWithID(t *testing.T, brokers []string, topic, id string) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(t, err)
	defer cl.Close()

	rec := &kgo.Record{Topic: topic, Key: []byte(sourceType), Value: encodeRecord(t, id)}
	require.NoError(t, cl.ProduceSync(context.Background(), rec).FirstErr())
}

// dbRowCount — точный count(*) по id в изолированной схеме.
func dbRowCount(t *testing.T, ctx context.Context, pg *testkit.Postgres, id string) int {
	t.Helper()
	var n int
	require.NoError(t, pg.Pool.QueryRow(ctx,
		"SELECT count(*) FROM events WHERE id = $1", id).Scan(&n))
	return n
}

// TestConsume_DedupFailOpen_KillRedis — канонический сценарий П17.
func TestConsume_DedupFailOpen_KillRedis(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	bs := brokers(t)
	topic := uniqueName("events-consume-dedupkill")
	group := uniqueName("g-dedupkill")
	testkit.CreateTopic(ctx, t, bs, topic, 1)

	pg := testkit.NewPostgres(ctx, t)
	require.NoError(t, store.MigrateUp(pg.MigrateDSN))
	batcher := repo.NewBatcher(pg.Pool)

	// Redis за туннелем: Kill/Reopen управляют каналом, не самим Redis.
	proxy := testkit.StartRedisProxy(t, testkit.RedisAddr(t))
	rdb := redis.NewClient(&redis.Options{Addr: proxy.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	dc := metrics.NewDedup()
	d := dedup.NewClient(rdb, killTTL)

	// Дедуп-фильтр поверх хранилища: дубликаты отбрасываются до БД,
	// отказ Redis переводит поток в fail-open.
	handler := consume.NewDedupFilter(d, dc, consume.NewStoreHandler(batcher))

	c, err := consume.New(consume.Options{
		Brokers: bs,
		Topic:   topic,
		GroupID: group,
		Handler: handler,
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
			t.Error("consume: Run не завершился за 10s")
		}
	})

	run := fmt.Sprintf("%d", time.Now().UnixNano())
	id := fmt.Sprintf("dk-%s", run)

	// Этап 1: первое событие — обычный путь, acquired → в БД.
	publishWithID(t, bs, topic, id)
	waitUntil(t, func() bool { return dbRowCount(t, ctx, pg, id) == 1 },
		"первое событие не дошло до БД")
	waitUntil(t, func() bool {
		a, _, _ := dc.Snapshot()
		return a >= 1
	}, "acquired-метрика не зафиксировала захват")

	// Этап 2: Redis умирает — реальный разрыв туннеля.
	proxy.Kill()

	// Этап 3: дубликат при мёртвом Redis: fail-open, БД держит одну строку.
	publishWithID(t, bs, topic, id)
	waitUntil(t, func() bool {
		_, _, f := dc.Snapshot()
		return f >= 1
	}, "метрика деградации (fail-open) не выросла при мёртвом Redis")
	require.Equal(t, 1, dbRowCount(t, ctx, pg, id),
		"дубликат при мёртвом Redis должен быть пойман уникальным индексом: ровно одна строка")

	// Этап 4: Redis вернулся — дедуп снова в строю.
	proxy.Reopen()
	publishWithID(t, bs, topic, id)
	waitUntil(t, func() bool {
		a, dup, _ := dc.Snapshot()
		// Либо duplicate (ключ ещё жив), либо acquired (TTL истёк) —
		// в обоих случаях Redis реально отвечал на Acquire.
		return a+dup >= 2
	}, "после Reopen Redis не отвечает на Acquire")
	require.Equal(t, 1, dbRowCount(t, ctx, pg, id),
		"после восстановления Redis строка по-прежнему одна")
}

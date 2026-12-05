// kill_redis_midflight_test.go — П22: Redis умирает ПОСРЕДИ потока
// обработки, а не между батчами (kill_redis_test.go — между батчами).
//
// Сценарий (реальные Kafka + Postgres + Redis за туннелем):
//  1. Публикуются 4 события одним source (одна партиция) ДО старта
//     консюмера — батч придёт одним куском.
//  2. Консюмер стартует. Метрика-хук рвёт Redis-туннель ровно в момент
//     первого успешного Acquire: смерть Redis происходит внутри батча —
//     первое событие прошло через дедуп, остальные получают реальный
//     сетевой отказ (dial refused / io.EOF), не мок.
//  3. Семантика fail-open (dedup_filter.go): отказавшие события не
//     теряются и не блокируют батч — уходят в БД; дубли ловит
//     уникальный индекс (source,id); метрика fail-open растёт.
//  4. Ретрай-сценарий: Redis возвращается, консюмер рестартует той же
//     группой (офсеты не коммитились — топик перечитывается с начала,
//     at-least-once). Повторная доставка: acquired-ключи ещё живы →
//     duplicate (или acquired, если TTL истёк — обе ветки корректны),
//     fail-open-события захватывают ключи заново — их ключи не
//     ставились. Итог: в БД по-прежнему ровно 4 строки — потерь нет,
//     дублей нет.
//
// Инвариант «в БД ровно 4 строки» проверяется на каждом этапе.
package consume_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/johnbykov1989/eventpipe/internal/consume"
	"github.com/johnbykov1989/eventpipe/internal/dedup"
	"github.com/johnbykov1989/eventpipe/internal/store"
	"github.com/johnbykov1989/eventpipe/internal/store/repo"
	"github.com/johnbykov1989/eventpipe/testkit"
)

// midflightTTL — TTL дедупа midflight-теста: должен пережить смерть
// и рестарт консюмера, чтобы acquired-событие на повторной доставке
// увидело живой ключ (duplicate). Даже при истечении инвариант
// «ровно 4 строки» не ломается — его держит уникальный индекс П12.
const midflightTTL = 30 * time.Second

// hookMetrics — consume.DedupMetrics с хуком: даёт детерминированный
// момент смерти Redis — ровно при первом успешном Acquire внутри
// батча. Все счётчики атомарные: их пишет воркер-горутина, читает
// тест-горутина (правило -race).
type hookMetrics struct {
	onFirstAcquired func() // рвёт туннель при первом IncAcquired

	once      sync.Once
	acquired  atomic.Int64
	duplicate atomic.Int64
	failOpen  atomic.Int64
}

func (m *hookMetrics) IncAcquired() {
	if m.acquired.Add(1) == 1 && m.onFirstAcquired != nil {
		m.once.Do(m.onFirstAcquired)
	}
}

func (m *hookMetrics) IncDuplicate() {
	m.duplicate.Add(1)
}

func (m *hookMetrics) IncFailOpen() {
	m.failOpen.Add(1)
}

// Snapshot — вектор счётчиков (те же три значения, что у метрик дедупа).
func (m *hookMetrics) Snapshot() (acquired, duplicate, failOpen int64) {
	return m.acquired.Load(), m.duplicate.Load(), m.failOpen.Load()
}

// runCtl — управление прогоном Run: один канал done вычитается ровно
// один раз (этапом или cleanup'ом — за кем первый выход), иначе повторное
// ожидание висит на пустом канале до таймаута и ложно рапортует о зависании.
type runCtl struct {
	cancel func()
	done   chan error
	reaped atomic.Bool
}

// reapRun отменяет ctx и ждёт nil от Run; после вычита канал помечен —
// повторный вызов (cleanup после штатного завершения) — no-op.
func reapRun(t *testing.T, rc *runCtl, label string) {
	t.Helper()
	rc.cancel()
	if rc.reaped.CompareAndSwap(false, true) {
		select {
		case err := <-rc.done:
			require.NoError(t, err, "%s: Run вернул ошибку при отмене ctx", label)
		case <-time.After(10 * time.Second):
			t.Errorf("%s: Run не завершился за 10s", label)
		}
	}
}

// TestConsume_DedupKillMidflight — канонический сценарий П22.
func TestConsume_DedupKillMidflight(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	bs := brokers(t)
	topic := uniqueName("events-consume-dedupmid")
	group := uniqueName("g-dedupmid")
	testkit.CreateTopic(ctx, t, bs, topic, 1)

	pg := testkit.NewPostgres(ctx, t)
	require.NoError(t, store.MigrateUp(pg.MigrateDSN))
	batcher := repo.NewBatcher(pg.Pool)

	// Redis за туннелем: Kill/Reopen управляют каналом, не самим Redis.
	proxy := testkit.StartRedisProxy(t, testkit.RedisAddr(t))
	rdb := redis.NewClient(&redis.Options{Addr: proxy.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	dc := &hookMetrics{}
	d := dedup.NewClient(rdb, midflightTTL)
	handler := consume.NewDedupFilter(d, dc, consume.NewStoreHandler(batcher))

	newConsumer := func() *consume.Consumer {
		c, err := consume.New(consume.Options{
			Brokers: bs,
			Topic:   topic,
			GroupID: group,
			Handler: handler,
		})
		require.NoError(t, err)
		return c
	}

	run := fmt.Sprintf("%d", time.Now().UnixNano())
	ids := []string{
		fmt.Sprintf("dkm-%s-0", run),
		fmt.Sprintf("dkm-%s-1", run),
		fmt.Sprintf("dkm-%s-2", run),
		fmt.Sprintf("dkm-%s-3", run),
	}
	total := func() int {
		n := 0
		for _, id := range ids {
			n += dbRowCount(t, ctx, pg, id)
		}
		return n
	}

	// Этап 1: публикация ДО старта консюмера — 4 события одной
	// партиции, батч придёт одним куском (правило real-only:
	// реальный продюсер, реальный брокер).
	for _, id := range ids {
		publishWithID(t, bs, topic, id)
	}

	// Этап 2: смерть Redis ровно при первом успешном Acquire.
	killRedis := make(chan struct{})
	dc.onFirstAcquired = func() {
		proxy.Kill()
		close(killRedis)
	}

	c := newConsumer()
	rc := &runCtl{cancel: func() {}, done: make(chan error, 1)}
	{
		runCtx, cancel := context.WithCancel(ctx)
		rc.cancel = cancel
		go func() { rc.done <- c.Run(runCtx) }()
	}
	t.Cleanup(func() { reapRun(t, rc, "первый прогон") })

	// Этап 3: инварианты живого потока: первое событие прошло дедуп,
	// остальные получили fail-open, батч не оборвался — все 4 в БД.
	waitUntil(t, func() bool {
		a, _, f := dc.Snapshot()
		return a >= 1 && f >= 3 && total() == 4
	}, "смерть Redis посреди батча: события не дошли до БД")

	a, _, f := dc.Snapshot()
	require.Equal(t, int64(1), a,
		"после смерти Redis Acquire больше не должен успевать (a=%d, f=%d)", a, f)
	require.Equal(t, int64(3), f,
		"каждое событие после смерти Redis должно быть fail-open")
	select {
	case <-killRedis:
	default:
		t.Error("хук смерти Redis не сработал")
	}

	// Этап 4: штатное выключение первого прогона: отменить ctx, дождаться
	// Run, затем Close — порядок обязателен (контракт Run). reapRun
	// вычитает done ровно один раз: после этого cleanup — no-op.
	reapRun(t, rc, "первый прогон (этап 4)")
	require.NoError(t, c.Close(ctx))

	// Этап 5: Redis вернулся — ретрай повторной доставкой той же группой.
	// Офсеты не коммитились (CommitOnClose=false, CommitInterval=0):
	// топик перечитывается с начала — чистый at-least-once.
	proxy.Reopen()

	c2 := newConsumer()
	rc2 := &runCtl{cancel: func() {}, done: make(chan error, 1)}
	{
		runCtx2, cancel2 := context.WithCancel(ctx)
		rc2.cancel = cancel2
		go func() { rc2.done <- c2.Run(runCtx2) }()
	}
	t.Cleanup(func() { reapRun(t, rc2, "повторный прогон") })

	// Повторная доставка: каждое из 4 событий проходит дедуп — acquired
	// или duplicate (обе ветки корректны), после чего upsert — дубли
	// гасит уникальный индекс. Строка остаётся одна на каждое событие.
	// Сумма к моменту после ретрая: a (первый прогон) + 4 повторных.
	waitUntil(t, func() bool {
		a2, dup2, _ := dc.Snapshot()
		return a2+dup2 >= 5
	}, "повторная доставка: Redis не отвечает на Acquire после Reopen")

	a2, dup2, _ := dc.Snapshot()
	// Первый прогон внёс ровно a=1 в сумму; повторная доставка — ровно
	// 4 события (acquired или duplicate каждое).
	require.Equal(t, int64(4), (a2+dup2)-a,
		"ретрай: каждое из 4 событий прошло дедуп (a2=%d, dup2=%d)", a2, dup2)

	require.Equal(t, 4, total(),
		"инвариант no-loss/no-dup: в БД ровно 4 строки после ретрая")
}

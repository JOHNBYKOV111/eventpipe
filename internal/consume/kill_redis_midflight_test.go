// kill_redis_midflight_test.go — П22: Redis умирает ПОСРЕДИ потока
// обработки, а не между батчами (kill_redis_test.go — между батчами).
//
// Сценарий (реальные Kafka + Postgres + Redis за туннелем):
//  1. Публикуются 4 события одним source (одна партиция) ДО старта
//     консюмера — батч придёт одним куском.
//  2. Консюмер стартует. Метрика-хук рвёт Redis-туннель в момент
//     первого успешного захвата ключа. После перехода на AcquireBatch
//     захват атомарен на весь батч: единый roundtrip либо целиком
//     успешен, либо целиком отказал — промежуточного состояния
//     «половина ключей захвачена» не существует. Поэтому смерть
//     детерминированно наступает сразу ПОСЛЕ успешного батчевого
//     roundtrip'а первого батча: его события acquired, ключи стоят.
//     Если консюмер успел начать следующий батч — он целиком fail-open.
//  3. Инвариант П17 «ничего не теряется»: все 4 события доходят до БД
//     независимо от того, acquired они или fail-open; дубли гасит
//     уникальный индекс (source,id).
//  4. Ретрай-сценарий: Redis возвращается, консюмер рестартует той же
//     группой (офсеты не коммитились — топик перечитывается с начала,
//     at-least-once). Повторная доставка: каждое из 4 событий проходит
//     дедуп — acquired-ключи первого батча ещё живы → duplicate,
//     никогда не ставившиеся (fail-open) → acquired. Обе ветки
//     корректны. Итог: в БД ровно 4 строки — потерь нет, дублей нет.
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
// момент смерти Redis — при первом успешном захвате ключа. Все
// счётчики атомарные: их пишет воркер-горутина, читает тест-горутина
// (правило -race).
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

	// Этап 2: смерть Redis при первом успешном захвате ключа — то есть
	// сразу после завершения батчевого roundtrip'а первого батча
	// (атомарность AcquireBatch делает «смерть строго внутри захвата»
	// неотличимой от смерти до или после него: батч либо целиком
	// acquired, либо целиком fail-open).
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

	// Этап 3: инварианты живого потока: первый батч прошёл дедуп
	// целиком (a >= 1 — хук сработал на его захвате), все 4 события
	// в БД — батчевая атомарность исключает потерю «половины батча».
	waitUntil(t, func() bool {
		a, _, _ := dc.Snapshot()
		return a >= 1 && total() == 4
	}, "смерть Redis посреди обработки: события не дошли до БД")

	a, _, _ := dc.Snapshot()
	require.GreaterOrEqual(t, a, int64(1),
		"хук смерти должен срабатывать на успешно захваченном батче (a=%d)", a)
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
	// (ключ не ставился: fail-open первого прогона) или duplicate (ключ
	// жив: acquired первого прогона). Обе ветки корректны, после чего
	// upsert — дубли гасит уникальный индекс. Сумма растёт ровно на 4.
	waitUntil(t, func() bool {
		a2, dup2, _ := dc.Snapshot()
		return a2+dup2 >= a+4
	}, "повторная доставка: Redis не отвечает на Acquire после Reopen")

	a2, dup2, _ := dc.Snapshot()
	// Первый прогон внёс a в сумму; повторная доставка — ровно 4 события
	// (acquired или duplicate каждое), независимо от того, сколько
	// батчей увидел брокер.
	require.Equal(t, int64(4), (a2+dup2)-a,
		"ретрай: каждое из 4 событий прошло дедуп (a2=%d, dup2=%d)", a2, dup2)

	require.Equal(t, 4, total(),
		"инвариант no-loss/no-dup: в БД ровно 4 строки после ретрая")
}

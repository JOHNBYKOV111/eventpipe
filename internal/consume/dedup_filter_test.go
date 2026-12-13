// dedup_filter_test.go — П17: дедуп-фильтр в конвейере против реального
// Redis (правило 4 — real-only). Проверяются три ветки фильтра:
//  1. acquired — событие проходит в next-хендлер;
//  2. duplicate — отбрасывается до хранилища, next не вызывается;
//  3. fail-open — реальный отказ Redis (dial refused на закрытый порт,
//     не мок) не блокирует поток: батч целиком уходит в next, метрика
//     деградации инкрементируется один раз на батч (гранулярность
//     fail-open после перехода на AcquireBatch).
//
// Плюс компенсация: acquired-ключ ставится до записи — при ошибке next
// фильтр обязан DEL'ить ключи, иначе повторная доставка потеряла бы
// события. Проверка: после ошибки ключ снова доступен для захвата.
package consume_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/johnbykov1989/eventpipe/internal/consume"
	"github.com/johnbykov1989/eventpipe/internal/dedup"
	"github.com/johnbykov1989/eventpipe/internal/eventpipev1"
	"github.com/johnbykov1989/eventpipe/testkit"
)

const filterTTL = time.Second

// memMetrics — счётчики метрик дедупа в памяти: сигнатурная совместимость
// с продакшн-реализацией obs/metrics (sync/atomic, правило 9). Это не мок
// Redis — мокается только наблюдение метрик, вся логика против реального
// Redis.
type memMetrics struct {
	acquired  atomic.Int64
	duplicate atomic.Int64
	failOpen  atomic.Int64
}

func (m *memMetrics) IncAcquired()  { m.acquired.Add(1) }
func (m *memMetrics) IncDuplicate() { m.duplicate.Add(1) }
func (m *memMetrics) IncFailOpen()  { m.failOpen.Add(1) }

// mkConsumed — событие конвейера с уникальным в рамках теста id.
func mkConsumed(run string, i int) consume.Consumed {
	return consume.Consumed{
		Source: "dedup.test",
		Event: &eventpipev1.Event{
			Id: fmt.Sprintf("%s-%02d", run, i),
		},
	}
}

// collectingNext — next-хендлер: копит пришедшие события и опционально
// возвращает заданную ошибку (для проверки компенсации).
type collectingNext struct {
	seen []consume.Consumed
	err  error
}

func (c *collectingNext) handle(_ context.Context, events []consume.Consumed) error {
	c.seen = append(c.seen, events...)
	return c.err
}

// TestDedupFilter_AcquiredAndDuplicate — ветки 1–2: первое событие
// проходит (acquired), повтор в том же батче отбрасывается (duplicate),
// next вызывается ровно один раз с одним элементом.
func TestDedupFilter_AcquiredAndDuplicate(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	rdb := testkit.NewRedis(ctx, t)
	run := fmt.Sprintf("%d", time.Now().UnixNano())

	var m memMetrics
	next := &collectingNext{}
	filter := consume.NewDedupFilter(dedup.NewClient(rdb, filterTTL), &m, next.handle)

	events := []consume.Consumed{mkConsumed(run, 0), mkConsumed(run, 0)}
	require.NoError(t, filter(ctx, events))

	require.Len(t, next.seen, 1, "дубликат не должен доходить до хранилища")
	require.Equal(t, events[0].Event.Id, next.seen[0].Event.Id)
	require.EqualValues(t, 1, m.acquired.Load())
	require.EqualValues(t, 1, m.duplicate.Load())
	require.Zero(t, m.failOpen.Load())
}

// TestDedupFilter_NextNotCalledOnAllDuplicates — весь батч дубликатов:
// хранилище не дёргается вообще (next-вызовов ноль).
func TestDedupFilter_NextNotCalledOnAllDuplicates(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	rdb := testkit.NewRedis(ctx, t)
	run := fmt.Sprintf("%d", time.Now().UnixNano())

	var m memMetrics
	// Первый прогон захватывает ключи.
	first := &collectingNext{}
	filter1 := consume.NewDedupFilter(dedup.NewClient(rdb, filterTTL), &m, first.handle)
	require.NoError(t, filter1(ctx, []consume.Consumed{mkConsumed(run, 0), mkConsumed(run, 1)}))
	require.Len(t, first.seen, 2)

	// Второй прогон с теми же событиями: всё — дубликаты.
	second := &collectingNext{}
	filter2 := consume.NewDedupFilter(dedup.NewClient(rdb, filterTTL), &m, second.handle)
	require.NoError(t, filter2(ctx, []consume.Consumed{mkConsumed(run, 0), mkConsumed(run, 1)}))
	require.Empty(t, second.seen, "батч из дубликатов не должен доходить до хранилища")
	require.EqualValues(t, 2, m.duplicate.Load())
}

// TestDedupFilter_FailOpenOnRedisUnavailable — ветка 3: реальный отказ
// Redis (dial refused — порт 1, ни один процесс там не слушает; это
// настоящий сетевой отказ, а не мок). Поток не блокируется: батч целиком
// проходит в next одним вызовом, метрика деградации инкрементируется
// один раз на батч (гранулярность fail-open после перехода на
// AcquireBatch), ошибки наверх нет.
func TestDedupFilter_FailOpenOnRedisUnavailable(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	// deadRedis — реальный клиент к реально закрытому адресу: батчевый
	// AcquireBatch даст dial refused на весь батч сразу.
	deadRedis := redis.NewClient(&redis.Options{
		Addr:         "127.0.0.1:1",
		DialTimeout:  time.Second,
		ReadTimeout:  time.Second,
		WriteTimeout: time.Second,
	})
	t.Cleanup(func() { _ = deadRedis.Close() })
	run := fmt.Sprintf("%d", time.Now().UnixNano())

	var m memMetrics
	next := &collectingNext{}
	filter := consume.NewDedupFilter(dedup.NewClient(deadRedis, filterTTL), &m, next.handle)

	events := []consume.Consumed{mkConsumed(run, 0), mkConsumed(run, 1), mkConsumed(run, 2)}
	require.NoError(t, filter(ctx, events), "fail-open: ошибка Redis не должна ронять обработку")

	require.Len(t, next.seen, 3, "при недоступном Redis события уходят в хранилище без дедупа")
	for i, seen := range next.seen {
		require.Equal(t, events[i].Event.Id, seen.Event.Id, "порядок и состав батча сохранены")
	}
	require.EqualValues(t, 1, m.failOpen.Load(), "fail-open батчевый: один roundtrip на батч — один инкремент")
	require.Zero(t, m.acquired.Load())
}

// TestDedupFilter_CompensationReleasesKeysOnError — компенсация: acquired-
// ключ ставится до записи; при ошибке next фильтр DEL'ит ключи, и вторая
// доставка снова захватывает их (событие не теряется навсегда за живым
// ключом).
func TestDedupFilter_CompensationReleasesKeysOnError(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	rdb := testkit.NewRedis(ctx, t)
	run := fmt.Sprintf("%d", time.Now().UnixNano())

	var m memMetrics

	// Первый прогон: next падает — фильтр должен компенсировать ключи.
	failing := &collectingNext{err: fmt.Errorf("repo: down")}
	filterErr := consume.NewDedupFilter(dedup.NewClient(rdb, filterTTL), &m, failing.handle)
	err := filterErr(ctx, []consume.Consumed{mkConsumed(run, 0), mkConsumed(run, 1)})
	require.Error(t, err, "ошибка next должна возвращаться наверх")

	// Второй прогон с теми же событиями: компенсация сняла ключи —
	// события снова acquired, значит повторная доставка дойдёт до БД.
	ok := &collectingNext{}
	filterOk := consume.NewDedupFilter(dedup.NewClient(rdb, filterTTL), &m, ok.handle)
	require.NoError(t, filterOk(ctx, []consume.Consumed{mkConsumed(run, 0), mkConsumed(run, 1)}))
	require.Len(t, ok.seen, 2, "после компенсации события не должны потеряться за ключом")

	// Метрики: 2 acquired в первом прогоне + 2 во втором; duplicate — ноль.
	require.EqualValues(t, 4, m.acquired.Load())
	require.Zero(t, m.duplicate.Load())
}

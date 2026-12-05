// shutdown_test.go — П21: graceful shutdown консюмера против реального
// Kafka (правило real-only; процессный SIGTERM с exit 0 — в
// cmd/consumerd/shutdown_test.go, здесь — контракт Run: отмена ctx).
//
// Сценарии:
//  1. отмена ctx строго посреди обработки батча (барьер в обработчике) →
//     батч дописывается целиком на дожимном контексте, Close (CommitOnClose)
//     коммитит дожатые офсеты → рестарт той же группы не доставляет
//     повторов (тихое окно, приём П20);
//  2. обработчик медленнее ShutdownTimeout → дожим прерывается по ctx:
//     Run завершается штатно (прерванный батч — не сбой, at-least-once),
//     факт превышения читается и логируется владельцем (GraceExceeded,
//     InterruptedBatches) — не висит молча;
//  3. после Run+Close профиль горутин возвращается к baseline — ноль
//     посторонних.
package consume_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/johnbykov1989/eventpipe/internal/consume"
	"github.com/johnbykov1989/eventpipe/testkit"
)

const (
	// shutdownBatch — размер батча в дожимном сценарии.
	shutdownBatch = 10
	// shutdownPollStep — шаг поллинга по дедлайну (правило 6).
	shutdownPollStep = 50 * time.Millisecond
	// shutdownDeliveryDeadline — дедлайн доставки/завершения Run
	// (правило «узкие дедлайны», П17: переживает ./... -race).
	shutdownDeliveryDeadline = 30 * time.Second
	// shutdownQuietWindow — окно тишины после рестарта (приём П20):
	// коммит состоялся, повторной доставки нет.
	shutdownQuietWindow = 2 * time.Second
	// shutdownGrace — таймаут дожима в сценарии «медленный обработчик».
	shutdownGrace = 500 * time.Millisecond
	// shutdownGraceDeadline — дедлайн завершения Run в сценарии
	// «медленный обработчик»: grace + запас под -race. Доказательство
	// «не висит молча».
	shutdownGraceDeadline = 5 * time.Second
)

var shutdownSeq atomic.Int64

// shutdownSuffix — уникальный суффикс топика/группы (изоляция, правило 3).
func shutdownSuffix() string {
	return fmt.Sprintf("%d-%d", time.Now().UnixNano(), shutdownSeq.Add(1))
}

// shutdownBrokers — брокеры дев-стенда: TEST_KAFKA_BROKERS, fallback
// localhost:9092 (конвенция testkit, П16).
func shutdownBrokers() []string {
	if v := os.Getenv("TEST_KAFKA_BROKERS"); v != "" {
		return []string{v}
	}
	return []string{"localhost:9092"}
}

// shutdownWire — проводной формат produce.eventsJSON: id, type, payload,
// metadata. Декодируется consume.decodeRecord (версионный gate: без
// schema_version — совместимо).
func shutdownWire(id string) []byte {
	b, err := json.Marshal(map[string]any{
		"id":       id,
		"type":     "consd.shutdown",
		"payload":  json.RawMessage(`{}`),
		"metadata": map[string]string{},
	})
	if err != nil {
		panic(err)
	}
	return b
}

// shutdownPublish — публикация n записей одним source (source — ключ
// партиции, П14) через реальный ProduceSync.
func shutdownPublish(t *testing.T, topic, source string, n int) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(shutdownBrokers()...))
	require.NoError(t, err)
	defer cl.Close()
	recs := make([]*kgo.Record, 0, n)
	for i := 0; i < n; i++ {
		recs = append(recs, &kgo.Record{
			Topic: topic,
			Key:   []byte(source),
			Value: shutdownWire(source + "-" + strconv.Itoa(i)),
		})
	}
	require.NoError(t, cl.ProduceSync(context.Background(), recs...).FirstErr())
}

// shutdownSink — коллектор обработчика: id доставленных событий.
type shutdownSink struct {
	mu  sync.Mutex
	ids map[string]struct{}
}

func newShutdownSink() *shutdownSink {
	return &shutdownSink{ids: make(map[string]struct{})}
}

func (s *shutdownSink) add(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ids[id] = struct{}{}
}

func (s *shutdownSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.ids)
}

// shutdownBARRIER — барьер посреди обработки: обработчик закрывает begun
// на входе (сигнал «kill-окно открыто» — детерминизм, как в П20) и ждёт
// release с уважением ctx: на отменённом контексте возвращает ctx.Err()
// — ровно так оборвался бы батч без дожимного контекста.
type shutdownBarrier struct {
	once    sync.Once
	begun   chan struct{}
	release chan struct{}
}

func newShutdownBarrier() *shutdownBarrier {
	return &shutdownBarrier{begun: make(chan struct{}), release: make(chan struct{})}
}

func (b *shutdownBarrier) handler(sink *shutdownSink) consume.Handler {
	return func(ctx context.Context, events []consume.Consumed) error {
		b.once.Do(func() { close(b.begun) })
		select {
		case <-b.release:
		case <-ctx.Done():
			return ctx.Err()
		}
		for _, ev := range events {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			sink.add(ev.Event.Id)
		}
		return nil
	}
}

func (b *shutdownBarrier) waitBegun(t *testing.T, deadline time.Duration) {
	t.Helper()
	select {
	case <-b.begun:
	case <-time.After(deadline):
		t.Fatalf("обработчик не начал обработку за %v", deadline)
	}
}

// waitForRun — поллинг завершения Run по дедлайну (правило 6).
func waitForRun(t *testing.T, runErr <-chan error, deadline time.Duration) {
	t.Helper()
	select {
	case err := <-runErr:
		require.NoError(t, err)
	case <-time.After(deadline):
		t.Fatalf("Run не завершился за %v: shutdown висит молча", deadline)
	}
}

// dumpGoroutines — дамп всех горутин на момент фейла теста утечки:
// по стеку видно, чьи горутины не завершились (runWorker / kgo / redis).
func dumpGoroutines(t *testing.T, base, now int) {
	t.Helper()
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	t.Logf("GOROUTINE LEAK DUMP (baseline=%d, now=%d):\n%s", base, now, buf[:n])
}

// TestShutdown_DrainsInflightBatchAndCommits — отмена ctx строго посреди
// обработки: батч дописан целиком (дожим), офсеты закоммичены Close,
// рестарт той же группы не доставляет повторов.
func TestShutdown_DrainsInflightBatchAndCommits(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	brokers := shutdownBrokers()
	suf := shutdownSuffix()
	topic := "events-consume-shutdown-drain-" + suf
	group := "g-consd-shutdown-drain-" + suf
	source := "consd.shutdown.test"

	testkit.CreateTopic(ctx, t, brokers, topic, 1)
	shutdownPublish(t, topic, source, shutdownBatch)

	barrier := newShutdownBarrier()
	sink := newShutdownSink()

	c, err := consume.New(consume.Options{
		Brokers:         brokers,
		Topic:           topic,
		GroupID:         group,
		Handler:         barrier.handler(sink),
		CommitOnClose:   true,
		CommitInterval:  0, // детерминизм: только финальный коммит Close
		ShutdownTimeout: shutdownGrace,
	})
	require.NoError(t, err)

	runErr := make(chan error, 1)
	go func() { runErr <- c.Run(ctx) }()

	// Отмена ctx строго посреди обработки батча.
	barrier.waitBegun(t, shutdownDeliveryDeadline)
	cancel()
	// Отпускаем обработчик: батч дописывается на дожимном контексте —
	// ctx в обработчике жив (wctx), ctx.Err() не срабатывает.
	close(barrier.release)

	// Run завершается штатно: дожим уложился, батч не потерян.
	waitForRun(t, runErr, shutdownDeliveryDeadline)
	require.Equal(t, shutdownBatch, sink.count(), "батч должен быть дописан целиком после отмены ctx")

	// Финальный коммит дожатых офсетов (порядок in-flight → коммит).
	require.NoError(t, c.Close(context.Background()))

	// Рестарт той же группы: дожатый и закоммиченный батч не доставляется.
	restarted := newShutdownSink()
	c2, err := consume.New(consume.Options{
		Brokers: brokers,
		Topic:   topic,
		GroupID: group,
		Handler: func(_ context.Context, events []consume.Consumed) error {
			for _, ev := range events {
				restarted.add(ev.Event.Id)
			}
			return nil
		},
		CommitOnClose: false,
	})
	require.NoError(t, err)
	runErr2 := make(chan error, 1)
	go func() { runErr2 <- c2.Run(ctx) }()

	time.Sleep(shutdownQuietWindow)
	require.Equal(t, 0, restarted.count(), "закоммиченный дожатый батч не должен доставляться повторно")

	cancel()
	waitForRun(t, runErr2, shutdownDeliveryDeadline)
	require.NoError(t, c2.Close(context.Background()))
}

// TestShutdown_SlowHandlerInterruptedByGraceDeadline — обработчик дольше
// таймаута дожима: Run завершается штатно (прерванный батч — at-least-once,
// не сбой), факт превышения читается владельцем — не висит молча.
func TestShutdown_SlowHandlerInterruptedByGraceDeadline(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	brokers := shutdownBrokers()
	suf := shutdownSuffix()
	topic := "events-consume-shutdown-slow-" + suf
	group := "g-consd-shutdown-slow-" + suf

	testkit.CreateTopic(ctx, t, brokers, topic, 1)
	shutdownPublish(t, topic, "consd.slow.test", 1)

	barrier := newShutdownBarrier()
	sink := newShutdownSink()

	c, err := consume.New(consume.Options{
		Brokers:         brokers,
		Topic:           topic,
		GroupID:         group,
		Handler:         barrier.handler(sink),
		CommitOnClose:   false,
		ShutdownTimeout: shutdownGrace,
	})
	require.NoError(t, err)

	runErr := make(chan error, 1)
	go func() { runErr <- c.Run(ctx) }()

	barrier.waitBegun(t, shutdownDeliveryDeadline)
	// Отмена родительского ctx: poll умирает, дожим начался. release НЕ
	// открываем — обработчик висит до истечения ShutdownTimeout, затем
	// wctx отменяется и обработчик завершается по ctx.
	cancel()

	// Run завершается в пределах grace + запас: доказательство «не висит
	// молча» (правило реального времени: дедлайн = grace + запас, не 30s).
	waitForRun(t, runErr, shutdownGraceDeadline)
	require.True(t, c.GraceExceeded(), "дожим должен быть прерван по таймауту")
	require.EqualValues(t, 1, c.InterruptedBatches(), "ровно один прерванный батч")

	require.NoError(t, c.Close(context.Background()))
}

// TestShutdown_NoGoroutineLeaks — после Run+Close профиль горутин
// возвращается к baseline: ноль посторонних. Без t.Parallel: baseline
// горутин стабилен только вне параллельного прогона (к моменту serial
// теста параллельные уже завершены).
func TestShutdown_NoGoroutineLeaks(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	brokers := shutdownBrokers()
	suf := shutdownSuffix()
	topic := "events-consume-shutdown-leak-" + suf
	group := "g-consd-shutdown-leak-" + suf

	testkit.CreateTopic(ctx, t, brokers, topic, 1)
	shutdownPublish(t, topic, "consd.leak.test", 1)

	base := runtime.NumGoroutine()

	sink := newShutdownSink()
	c, err := consume.New(consume.Options{
		Brokers: brokers,
		Topic:   topic,
		GroupID: group,
		Handler: func(_ context.Context, events []consume.Consumed) error {
			for _, ev := range events {
				sink.add(ev.Event.Id)
			}
			return nil
		},
		CommitOnClose: false,
	})
	require.NoError(t, err)

	runErr := make(chan error, 1)
	go func() { runErr <- c.Run(ctx) }()

	// Дождаться фактической доставки: shutdown проверяем на живом
	// консюмере, а не сразу после старта.
	require.Eventually(t, func() bool { return sink.count() == 1 },
		shutdownDeliveryDeadline, shutdownPollStep)

	cancel()
	waitForRun(t, runErr, shutdownDeliveryDeadline)
	require.NoError(t, c.Close(context.Background()))

	// Воркеры и клиентские горутины kgo завершены: число горутин не
	// превышает baseline. Поллинг с дедлайном, не мгновенное
	// предположение (правило 6). При фейле — дамп горутин, чтобы видеть,
	// чьи именно горутины не завершились.
	deadline := time.Now().Add(10 * time.Second)
	for {
		now := runtime.NumGoroutine()
		if now <= base {
			return
		}
		if time.Now().After(deadline) {
			dumpGoroutines(t, base, now)
			t.Fatalf("после shutdown не должно оставаться посторонних горутин (baseline %d, факт %d)", base, now)
		}
		time.Sleep(shutdownPollStep)
	}
}

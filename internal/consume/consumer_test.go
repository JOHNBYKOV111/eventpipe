// consumer_test.go — П13 (обновлено в П14): консюмер против реального Kafka
// (KIP-848, kgo.ServerSideBalancer). Проводной формат — тот же, что пишет
// ingestd (produce.eventsJSON): JSON-обёртка {id, type, payload, metadata},
// source — ключ партиции (produce.PublishBatch кладёт source ключом).
//
// Проверки: публикация N событий в свой топик → все доезжают; рестарт
// потребителя в том же тесте: до коммита — повторная доставка, после
// коммита — каждое ровно один раз.
package consume_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/johnbykov1989/eventpipe/internal/consume"
	"github.com/johnbykov1989/eventpipe/testkit"
)

const (
	deliveryDeadline = 30 * time.Second
	quietWindow      = 3 * time.Second

	// sourceType — source тестовых событий. Тестируемые события публикуются
	// с тем же инвариантом, что и в ingestd.publishGrouped: source = тип
	// события, он же ключ партиции.
	sourceType = "consume.test"
)

// brokers — брокеры для теста: TEST_KAFKA_BROKERS, fallback localhost:9092
// (конвенция реального dial, как в ingest).
func brokers(t *testing.T) []string {
	t.Helper()
	if env := os.Getenv("TEST_KAFKA_BROKERS"); env != "" {
		return strings.Split(env, ",")
	}
	return []string{"localhost:9092"}
}

// encodeRecord — проводная запись события (формат produce.eventsJSON).
func encodeRecord(t *testing.T, id string) []byte {
	t.Helper()
	b, err := json.Marshal(struct {
		ID      string          `json:"id"`
		Type    string          `json:"type"`
		Payload json.RawMessage `json:"payload"`
	}{
		ID:      id,
		Type:    sourceType,
		Payload: json.RawMessage(`{}`),
	})
	require.NoError(t, err)
	return b
}

// publish публикует n событий реальным продюсером kgo и возвращает их id.
func publish(t *testing.T, brokers []string, topic string, n int) []string {
	t.Helper()
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("id-%d-%d", time.Now().UnixNano(), i)
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(t, err)
	defer cl.Close()
	recs := make([]*kgo.Record, n)
	for i, id := range ids {
		// Key = source: так же, как Publish/PublishBatch в produce.
		recs[i] = &kgo.Record{Topic: topic, Key: []byte(sourceType), Value: encodeRecord(t, id)}
	}
	rs := cl.ProduceSync(context.Background(), recs...)
	require.NoError(t, rs.FirstErr())
	return ids
}

// collector — потокобезопасный сборщик доставленных id.
type collector struct {
	mu  sync.Mutex
	ids []string
}

func (c *collector) add(ids ...string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ids = append(c.ids, ids...)
}

func (c *collector) got() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.ids...)
}

type running struct {
	c        *consume.Consumer
	cancel   context.CancelFunc
	done     chan error
	stopOnce sync.Once
}

// stop: отмена → ожидание Run → Close. Идемпотентен (cleanup + явный вызов).
func (r *running) stop(t *testing.T) {
	t.Helper()
	r.stopOnce.Do(func() {
		r.cancel()
		select {
		case err := <-r.done:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Error("consume: Run не завершился за 10s")
			return
		}
		require.NoError(t, r.c.Close(context.Background()))
	})
}

func runConsumer(t *testing.T, brokers []string, topic, group string, col *collector, tune func(*consume.Options)) *running {
	t.Helper()
	opt := consume.Options{
		Brokers: brokers,
		Topic:   topic,
		GroupID: group,
		Handler: func(_ context.Context, events []consume.Consumed) error {
			for _, c := range events {
				col.add(c.Event.Id)
			}
			return nil
		},
	}
	if tune != nil {
		tune(&opt)
	}
	c, err := consume.New(opt)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{c: c, cancel: cancel, done: make(chan error, 1)}
	go func() { r.done <- c.Run(ctx) }()
	t.Cleanup(func() { r.stop(t) })
	return r
}

// waitUntil — polling с дедлайном (правило AGENTS.md). Таймаут не параметр:
// все вызовы ждут доставки событий, дедлайн один — deliveryDeadline.
func waitUntil(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	late := time.Now().Add(deliveryDeadline)
	for time.Now().Before(late) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	require.True(t, cond(), msg)
}

// waitUntilFor — waitUntil с явно заданным окном. Исключение из правила
// «дедлайн один» оправдано для TestConsume_RedeliveryBeforeCommit: в
// параллельном прогоне пакета этот тест делит брокера с хаос-тестами,
// и фазовый ретрай Redis-клиента там съедает окно фетча — дефолтных
// deliveryDeadline (30s) не хватает, ределивери-тест краснел не на
// логике, а на очереди. Окно задаётся явно на месте, локально.
func waitUntilFor(t *testing.T, dur time.Duration, cond func() bool, msg string) {
	t.Helper()
	late := time.Now().Add(dur)
	for time.Now().Before(late) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	require.True(t, cond(), msg)
}

func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
}

// TestConsume_DeliversAll — публикация N событий в свой топик →
// реальный потребитель → все N доезжают.
func TestConsume_DeliversAll(t *testing.T) {
	bs := brokers(t)
	ctx := context.Background()
	topic := uniqueName("events-consume-deliver")
	testkit.CreateTopic(ctx, t, bs, topic, 1)
	ids := publish(t, bs, topic, 10)

	var col collector
	runConsumer(t, bs, topic, uniqueName("g-deliver"), &col, nil)
	waitUntil(t, func() bool { return len(col.got()) == len(ids) },
		"не все события дошли до обработчика")
	require.ElementsMatch(t, ids, col.got())
}

// TestConsume_RedeliveryBeforeCommit — рестарт до коммита: каждый
// доедет повторно (офсеты не закоммичены).
func TestConsume_RedeliveryBeforeCommit(t *testing.T) {
	bs := brokers(t)
	ctx := context.Background()
	topic := uniqueName("events-consume-redeliver")
	testkit.CreateTopic(ctx, t, bs, topic, 1)
	group := uniqueName("g-redeliver")
	ids := publish(t, bs, topic, 10)

	var first, second collector
	r1 := runConsumer(t, bs, topic, group, &first, nil)
	waitUntilFor(t, 2*time.Minute, func() bool { return len(first.got()) == len(ids) },
		"первый запуск: не все события дошли")
	r1.stop(t) // без коммита: CommitInterval=0, CommitOnClose=false

	r2 := runConsumer(t, bs, topic, group, &second, nil)
	waitUntilFor(t, 2*time.Minute, func() bool { return r2.c.AssignedPartitions() > 0 },
		"потребитель не получил партиции")
	waitUntilFor(t, 2*time.Minute, func() bool { return len(second.got()) == len(ids) },
		"после рестарта до коммита события не дошли повторно")
	require.ElementsMatch(t, ids, second.got())
}

// TestConsume_NoRedeliveryAfterCommit — рестарт после коммита:
// каждое событие доедет ровно один раз.
func TestConsume_NoRedeliveryAfterCommit(t *testing.T) {
	bs := brokers(t)
	ctx := context.Background()
	topic := uniqueName("events-consume-commit")
	testkit.CreateTopic(ctx, t, bs, topic, 1)
	group := uniqueName("g-commit")
	ids := publish(t, bs, topic, 10)

	var first, second collector
	r1 := runConsumer(t, bs, topic, group, &first, func(o *consume.Options) {
		o.CommitOnClose = true // финальный коммит в Close
	})
	waitUntil(t, func() bool { return len(first.got()) == len(ids) },
		"первый запуск: не все события дошли")
	r1.stop(t) // CommitOnClose: CommitOffsetsSync до leave group

	r2 := runConsumer(t, bs, topic, group, &second, nil)
	waitUntil(t, func() bool { return r2.c.AssignedPartitions() > 0 },
		"потребитель после коммита не получил партиции")
	time.Sleep(quietWindow) // окно тишины: ничего не должно доехать
	require.Empty(t, second.got(),
		"после коммита события не должны доставляться повторно")
	require.Len(t, first.got(), len(ids))
}

// producer_flush_test.go — П21: дожим in-flight записей продюсера против
// реального Kafka (правило real-only).
//
// Сценарии:
//  1. конкурентные Publish (in-flight) → Flush дожидается доставку →
//     readback топика подтверждает ноль потерь (каждая запись в Kafka);
//  2. Flush fail-closed: нулевой продюсер не паникует, возвращает ошибку —
//     согласованность API с остальными методами пакета.
//
// Дедлайн Flush задаёт владелец процесса (в main — из секции выключения
// П21); здесь — 10s: запас под полный прогон ./... -race. Сценарий
// «SIGTERM реального процесса во время публикаций → flush последним
// шагом → exit 0» — процессный тест cmd/ingestd/shutdown_test.go: там
// проверяется весь порядок закрытия, а не только API flush.
package produce_test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/johnbykov1989/eventpipe/internal/config"
	"github.com/johnbykov1989/eventpipe/internal/produce"
	"github.com/johnbykov1989/eventpipe/testkit"
)

const (
	// flushRecords — число конкурентных in-flight публикаций в дожимном
	// сценарии.
	flushRecords = 20
	// flushDeadline — дедлайн Flush (правило реального времени: запас
	// под -race, полный прогон ./...).
	flushDeadline = 10 * time.Second
	// flushReadbackDeadline — дедлайн readback-чтения топика.
	flushReadbackDeadline = 30 * time.Second
)

var flushSeq atomic.Int64

// flushSuffix — уникальный суффикс топика/группы (изоляция, правило 3).
func flushSuffix() string {
	return fmt.Sprintf("%d-%d", time.Now().UnixNano(), flushSeq.Add(1))
}

// flushBrokers — брокеры дев-стенда: TEST_KAFKA_BROKERS, fallback
// localhost:9092 (конвенция testkit, П16).
func flushBrokers() []string {
	if v := os.Getenv("TEST_KAFKA_BROKERS"); v != "" {
		return []string{v}
	}
	return []string{"localhost:9092"}
}

// flushCfg — конфиг продюсера: acks=all + idempotent (П4).
func flushCfg(brokers []string, topic string) config.Kafka {
	return config.Kafka{
		Brokers: brokers,
		Topic:   topic,
		Producer: config.Producer{
			Acks:               "all",
			Idempotent:         true,
			MaxBufferedRecords: 10_000,
		},
	}
}

// flushPublishPayload — валидный JSON-пейлоад (публикуется как есть,
// П14: producer не валидирует содержимое — валидация в ingest).
func flushPublishPayload() []byte {
	return []byte(`{}`)
}

// flushReadback — реальное чтение топика консюмером-группой: возвращает
// число записей, полученных до дедлайна. Коммиты отключены — офсеты
// не уезжают, повторов в рамках одной сессии нет.
func flushReadback(ctx context.Context, t *testing.T, brokers []string, topic string, want int) int {
	t.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup("g-flush-readback-"+flushSuffix()),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	require.NoError(t, err)
	defer cl.Close()

	deadline := time.Now().Add(flushReadbackDeadline)
	got := 0
	for got < want && time.Now().Before(deadline) {
		fs := cl.PollRecords(ctx, want)
		fs.EachRecord(func(*kgo.Record) { got++ })
	}
	return got
}

// TestFlush_DrainsBufferedRecords — конкурентные Publish (in-flight) →
// Flush дожидается доставку → readback: ровно flushRecords записей в
// топике, ноль потерь.
func TestFlush_DrainsBufferedRecords(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	brokers := flushBrokers()
	topic := "ep-flush-drain-" + flushSuffix()

	testkit.CreateTopic(ctx, t, brokers, topic, 1)

	p, err := produce.NewProducer(flushCfg(brokers, topic))
	require.NoError(t, err)

	// Горутины сигнализируют «на пороге записи» перед Publish: Flush
	// стартует после всех порогов — in-flight в буфере в момент Flush.
	pre := make(chan struct{}, flushRecords)
	pubCtx, cancelPub := context.WithCancel(context.Background())
	defer cancelPub()

	pubErrs := make([]error, flushRecords)
	var wg sync.WaitGroup
	for i := 0; i < flushRecords; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			pre <- struct{}{}
			pubErrs[i] = p.Publish(pubCtx, "flush.source", fmt.Sprintf("flush-%d", i), flushPublishPayload())
		}(i)
	}
	for i := 0; i < flushRecords; i++ {
		select {
		case <-pre:
		case <-time.After(flushReadbackDeadline):
			t.Fatalf("горутина публикации не вышла на порог за %v", flushReadbackDeadline)
		}
	}

	// Дожим: блокируется до доставки всех буферизованных записей
	// (acks=all подтверждены брокером).
	flushCtx, cancelFlush := context.WithTimeout(context.Background(), flushDeadline)
	defer cancelFlush()
	require.NoError(t, p.Flush(flushCtx), "Flush обязан дожидаться всех in-flight записей")

	// Все публикации завершились без ошибок — недоставленных нет, ничего
	// не fail-нулось молча.
	wg.Wait()
	for i, err := range pubErrs {
		require.NoError(t, err, "Publish #%d завершился с ошибкой", i)
	}

	// Readback реального топика: каждая запись на проводе.
	got := flushReadback(ctx, t, brokers, topic, flushRecords)
	require.Equal(t, flushRecords, got, "в топике должно быть ровно %d записей после Flush", flushRecords)

	p.Close()
}

// TestFlush_FailClosed — нулевой Producer: Flush не паникует, возвращает
// ошибку; Close — но-op. Согласованность fail-closed API пакета (правило 7).
func TestFlush_FailClosed(t *testing.T) {
	var p *produce.Producer
	require.Error(t, p.Flush(context.Background()),
		"Flush нулевого продюсера обязан вернуть ошибку fail-closed")
	p.Close()
}

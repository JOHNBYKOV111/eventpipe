// partitioner_test.go — П7: партиционирование по source.
//
// Два уровня проверки:
//  1. Юнит: StickyKeyPartitioner — hash по source (ключ записи), не round-robin:
//     один source → всегда одна партиция; два разных инстанса партиционера дают
//     одинаковый результат для одного source (детерминизм, а не состояние батча);
//     20 разных source не схлопываются в одну партицию; пустой ключ — без паники.
//  2. Интеграция против РЕАЛЬНОГО Kafka (real-only): 50 событий трёх source →
//     PublishBatch → чтение реальным консьюмером → все события одного source
//     в одной партиции, порядок в партиции сохранён.
package produce_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/johnbykov1989/eventpipe/internal/config"
	"github.com/johnbykov1989/eventpipe/internal/produce"
	"github.com/johnbykov1989/eventpipe/testkit"
)

const (
	p7Topic        = "events"
	p7Partitions   = int32(6) // дефолт конфига из П0 (Design decisions, п. 5)
	p7EventCount   = 50
	p7SourceCount  = 3
	p7PollDeadline = 30 * time.Second
)

// p7Sources — три источника, как в плане П7.
var p7Sources = []string{"checkout", "billing", "mobile"}

// TestPartitioner_SameSourceAlwaysSamePartition — ядро П7 на юнит-уровне:
// 50 последовательных вызовов Partition с одним source дают одну и ту же
// партицию. Round-robin этот тест проваливает на второй записи.
func TestPartitioner_SameSourceAlwaysSamePartition(t *testing.T) {
	p := produce.SourcePartitioner()

	for _, src := range p7Sources {
		var parts []int32
		for i := 0; i < p7EventCount; i++ {
			part := p.Partition(p7Topic, p7Partitions, &kgo.Record{Key: []byte(src)})
			require.GreaterOrEqual(t, part, int32(0),
				"source %q: партиция вне диапазона", src)
			require.Less(t, part, p7Partitions,
				"source %q: партиция вне диапазона", src)
			parts = append(parts, part)
		}
		for i, part := range parts {
			require.Equal(t, parts[0], part,
				"source %q: запись %d попала в другую партицию — sticky нарушен", src, i)
		}
	}
}

// TestPartitioner_DeterministicAcrossInstances — hash, а не состояние: два
// независимых партиционера для одного source дают одну и ту же партицию.
// Гарантирует повторяемость распределения между рестартами продюсера.
func TestPartitioner_DeterministicAcrossInstances(t *testing.T) {
	p1 := produce.SourcePartitioner()
	p2 := produce.SourcePartitioner()

	for _, src := range p7Sources {
		rec := &kgo.Record{Key: []byte(src)}
		require.Equal(t,
			p1.Partition(p7Topic, p7Partitions, rec),
			p2.Partition(p7Topic, p7Partitions, rec),
			"source %q: разные инстансы партиционера дали разные партиции", src)
	}
}

// TestPartitioner_SpreadsSources — hash обязан распределять: 20 разных
// source занимают минимум 2 партиции из 6. Заодно проверяет диапазон.
func TestPartitioner_SpreadsSources(t *testing.T) {
	p := produce.SourcePartitioner()

	seen := map[int32]struct{}{}
	for i := 0; i < 20; i++ {
		src := fmt.Sprintf("src-%02d", i)
		part := p.Partition(p7Topic, p7Partitions, &kgo.Record{Key: []byte(src)})
		require.GreaterOrEqual(t, part, int32(0))
		require.Less(t, part, p7Partitions)
		seen[part] = struct{}{}
	}
	require.Greater(t, len(seen), 1,
		"20 разных source легли в одну партицию — это не hash-распределение")
}

// TestPartitioner_EmptyKey_NoPanic — пустой source (nil-ключ) не роняет
// партиционер: граница может пропустить такое событие до валидации.
func TestPartitioner_EmptyKey_NoPanic(t *testing.T) {
	p := produce.SourcePartitioner()

	part := p.Partition(p7Topic, p7Partitions, &kgo.Record{})
	require.GreaterOrEqual(t, part, int32(0))
	require.Less(t, part, p7Partitions)
}

// p7EnsureTopic — создаёт топик ровно с 6 партициями (дефолт П0) и убеждается
// в фактической конфигурации: если партиций меньше, тест на «один source —
// одна партиция» проходил бы тривиально и ничего не доказывал.
func p7EnsureTopic(ctx context.Context, t *testing.T, brokers []string, topic string) {
	t.Helper()

	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(t, err, "клиент для создания топика")
	defer cl.Close()

	adm := kadm.NewClient(cl)
	res, err := adm.CreateTopic(ctx, p7Partitions, 1, nil, topic)
	require.NoError(t, err, "запрос создания топика %s", topic)
	if res.Err != nil {
		// Уже существует (например, осиротевший от прошлого прогона) —
		// не фатально: фактическую конфигурацию проверим ниже.
		t.Logf("create topic: %v (возможно, уже существует — проверяем конфигурацию)", res.Err)
	}

	topics, err := adm.ListTopics(ctx, topic)
	require.NoError(t, err, "чтение метаданных топика")
	info, ok := topics[topic]
	require.True(t, ok, "топик %s должен существовать", topic)
	require.Equal(t, int(p7Partitions), len(info.Partitions),
		"топик должен иметь %d партиций (П7): иначе проверка «один source — одна партиция» ничего не доказывает", p7Partitions)
}

// p7Cfg — конфигурация продюсера для П7 против тестового кластера.
func p7Cfg(brokers []string, topic string) config.Kafka {
	return config.Kafka{
		Brokers:    brokers,
		Topic:      topic,
		Partitions: int(p7Partitions),
		GroupID:    "eventpipe-p7-test",
		Producer: config.Producer{
			MaxBufferedRecords: 10000,
			Acks:               "all",
			Idempotent:         true,
		},
	}
}

// TestPublish_PartitioningBySource_P7 — интеграционная проверка П7 против
// РЕАЛЬНОГО Kafka (real-only, без моков):
//  1. PublishBatch из 50 событий трёх source (по плану: 50 событий, 3 source);
//  2. чтение реальным консьюмером из реального топика с 6 партициями;
//  3. все события одного source — в одной партиции;
//  4. порядок событий одного source в партиции сохранён (offset-порядок).
func TestPublish_PartitioningBySource_P7(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	brokers := testkit.KafkaBrokers(t)
	topic := "ep-p7-" + testkit.RunID(t)
	p7EnsureTopic(ctx, t, brokers, topic)

	prod, err := produce.NewProducer(p7Cfg(brokers, topic))
	require.NoError(t, err, "конфигурация продюсера")
	defer prod.Close()

	// 50 событий, три source по кругу: i%3. Внутри каждого source порядок
	// публикации — по возрастанию глобального индекса. PublishBatch принимает
	// один source на вызов — собираем батчи по source.
	sources := make([]string, p7EventCount)
	payloads := make([][]byte, p7EventCount)
	for i := 0; i < p7EventCount; i++ {
		sources[i] = p7Sources[i%p7SourceCount]
		payloads[i] = []byte(fmt.Sprintf(`{"id":"ev-%02d","type":"p7","payload":{"k":"v"}}`, i))
	}
	perSource := make([][][]byte, p7SourceCount)
	for i := 0; i < p7EventCount; i++ {
		si := i % p7SourceCount
		perSource[si] = append(perSource[si], payloads[i])
	}

	for si, src := range p7Sources {
		statuses, err := prod.PublishBatch(ctx, src, perSource[si])
		require.NoError(t, err, "source %q: инфраструктура здорова, батч в лимите", src)
		require.Len(t, statuses, len(perSource[si]))
		for _, st := range statuses {
			require.NoError(t, st.Err, "source %q: событие должно опубликоваться", src)
		}
	}

	// Реальный консьюмер: group-readback, с начала топика.
	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup("p7-readback-"+testkit.RunID(t)),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	require.NoError(t, err)
	defer consumer.Close()

	type p7Rec struct {
		part int32
		id   string
	}
	bySource := make(map[string][]p7Rec, p7SourceCount)

	require.NoError(t, testkit.Poll(ctx, t, p7PollDeadline, func() bool {
		fetches := consumer.PollRecords(ctx, p7EventCount)
		if err := fetches.Err(); err != nil {
			t.Fatalf("ошибка чтения обратно: %v", err)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			var wire struct {
				ID string `json:"id"`
			}
			require.NoError(t, json.Unmarshal(r.Value, &wire),
				"запись в Kafka должна быть валидным проводным JSON")
			bySource[string(r.Key)] = append(bySource[string(r.Key)],
				p7Rec{part: r.Partition, id: wire.ID})
		})
		total := 0
		for _, src := range p7Sources {
			total += len(bySource[src])
		}
		return total == p7EventCount
	}), "ожидали %d событий, прочитано %d", p7EventCount, func() int {
		total := 0
		for _, src := range p7Sources {
			total += len(bySource[src])
		}
		return total
	}())

	// Записи без ключа недопустимы: партиционирование по source невозможно.
	require.NotContains(t, bySource, "",
		"продюсер обязан ставить ключ записи = source (П7)")

	for si, src := range p7Sources {
		recs := bySource[src]

		// Ожидаемое число событий source: 17/17/16 по кругу i%3.
		wantCount := 0
		for i := 0; i < p7EventCount; i++ {
			if i%p7SourceCount == si {
				wantCount++
			}
		}
		require.Len(t, recs, wantCount, "source %q: неожиданное число событий", src)

		// Ядро П7: все события source — в одной партиции.
		parts := map[int32]struct{}{}
		for _, r := range recs {
			require.GreaterOrEqual(t, r.part, int32(0))
			require.Less(t, r.part, p7Partitions)
			parts[r.part] = struct{}{}
		}
		require.Len(t, parts, 1,
			"source %q: события разлетелись по %d партициям — sticky нарушен", src, len(parts))

		// Порядок внутри source: k-е событие source = глобальный индекс k*3+si.
		for k, r := range recs {
			global := k*p7SourceCount + si
			require.Equal(t, fmt.Sprintf("ev-%02d", global), r.id,
				"source %q: порядок нарушен в партиции %d на позиции %d", src, r.part, k)
		}
	}
}

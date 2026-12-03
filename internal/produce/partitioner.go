// Package produce — продюсер eventpipe.
//
// partitioner.go — П7: партиционирование по source.
//
// Design decisions, п. 5: hash по source, не round-robin. Продюсер ставит
// ключ записи = source, партиционер хеширует ключ в партицию детерминированно:
// один source — всегда одна партиция, при любом числе инстансов продюсера
// и между рестартами. Состояния нет — детерминизм тривиален и гонки исключены.
package produce

import (
	"hash/fnv"

	"github.com/twmb/franz-go/pkg/kgo"
)

// SourceHashPartitioner — детерминированный hash-партиционер П7.
//
// Вызовы Partition не зависят от истории: привязка source → партиция —
// чистая функция от байтов ключа. В отличие от round-robin (партиция =
// счётчик вызовов) один source всегда попадает в одну и ту же партицию.
type SourceHashPartitioner struct{}

// SourcePartitioner — партиционер П7: hash по source (ключу записи).
func SourcePartitioner() *SourceHashPartitioner {
	return &SourceHashPartitioner{}
}

// Partition — сопоставление записи партиции топика.
//
// Ключ записи = source (ставит producer.go). FNV-1a от ключа, маппинг в
// диапазон партиций. nil-запись и пустой ключ хешируются константой (offset
// basis FNV-1a): без паники, в диапазоне, детерминированно — граница может
// пропустить такое событие до валидации, падать партиционер не вправе.
func (*SourceHashPartitioner) Partition(topic string, numPartitions int32, rec *kgo.Record) int32 {
	if numPartitions <= 0 {
		return 0 // fail-safe: экзотический ввод не должен ломать партиционер
	}
	var key []byte
	if rec != nil {
		key = rec.Key
	}
	return int32(sourceHash(key) % uint32(numPartitions)) //nolint:gosec // результат < numPartitions (uint32), переполнения нет
}

// KafkaPartitioner — партиционер для продюсера (kgo.NewClient,
// kgo.RecordPartitioner): библиотечный StickyKeyPartitioner с тем же
// хешем sourceHash, что и в SourcePartitioner. Sticky-поведение franz-go
// остаётся только для записей без ключа (fail-safe); ключ обязателен:
// producer.go ставит в ключ source. Детерминизм для ключей — по FNV-1a,
// одинаков с юнит-путём: один source всегда в одной партиции.
func KafkaPartitioner() kgo.Partitioner {
	return kgo.StickyKeyPartitioner(kgo.KafkaHasher(sourceHash))
}

// sourceHash — детерминированный FNV-1a от source. Stdlib без зависимостей;
// результат одинаков на любой платформе и версии Go — распределение source
// по партициям стабильно между релизами (важно для консьюмеров, которые
// привязаны к расположению данных).
func sourceHash(key []byte) uint32 {
	h := fnv.New32a()
	_, _ = h.Write(key) // nil/пустой ключ: offset basis — константа, безопасно
	return h.Sum32()
}

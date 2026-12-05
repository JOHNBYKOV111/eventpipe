// dlq_writer.go — П19: реальная публикация ядовитых событий в
// events.dlq. Реализация шва consume.DLQWriter (duck typing: продюсер
// удовлетворяет интерфейсу консюмера без ссылки на его тип в методах,
// кроме самой структуры причины DLQCause — она принадлежит consume,
// чтобы consume не зависел от produce в обратную сторону).
//
// Reuse существующего kgo-клиента продюсера: второй пул соединений
// не заводим — один клиент обслуживает и основной поток, и DLQ
// (broker справится, poison — патология, не hot path).
//
// Заголовки-причины (согласованы с consume.DLQCause):
//
//	dlq_reason       — машинный код причины (consume.DLQReason*)
//	dlq_source       — ключ партиции исходной записи
//	dlq_error        — текст исходной ошибки (включая %w-цепочку)
//	dlq_attempts     — сколько обработок сделано (честный счётчик)
//	dlq_orig_topic   — исходный топик
//	dlq_partition    — исходная партиция
//	dlq_offset       — исходный offset
//
// Тело записи — сырой payload без ретуши (разбор — задача человека,
// осознанное решение v1); ключ — source: тот же партиционер FNV-1a,
// значит poison одного source лежит в одной партиции DLQ — удобно
// для ручного разбора.
//
// Ретраи публикации — НЕ здесь. Ошибка Write возвращается в
// PoisonQueue.OnPoison → наверх → offset не коммитится → запись
// вернётся (правило 4, реальный отказ). Ретраить публикацию в DLQ
// внутри писателя — значит при живом исчерпании увеличивать удержание
// потока на интервалах backoff: consume-ретрай уже покрывает
// восстановление Kafka без второго слоя повторов.
package produce

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/johnbykov1989/eventpipe/internal/consume"
)

// Имена заголовков — фиксированный контракт v1: dlqctl и ручной разбор
// ожидают именно их. Смена = миграция живых записей DLQ.
const (
	dlqHeaderReason    = "dlq_reason"
	dlqHeaderSource    = "dlq_source"
	dlqHeaderError     = "dlq_error"
	dlqHeaderAttempts  = "dlq_attempts"
	dlqHeaderOrigTopic = "dlq_orig_topic"
	dlqHeaderPartition = "dlq_partition"
	dlqHeaderOffset    = "dlq_offset"
)

// DLQWriter — публикатор ядовитых событий в DLQ-топик через существующий
// kgo-клиент. Удовлетворяет consume.DLQWriter (проверено сигнатурой Write).
type DLQWriter struct {
	client *kgo.Client
	topic  string
}

// NewDLQWriter — fail-closed: без клиента и без имени топика конструирование
// запрещено — тихая потеря poison недопустима.
func NewDLQWriter(client *kgo.Client, topic string) (*DLQWriter, error) {
	if client == nil {
		return nil, errors.New("produce: kafka client обязателен для dlq writer")
	}
	if topic == "" {
		return nil, errors.New("produce: имя dlq-топика пусто")
	}
	return &DLQWriter{client: client, topic: topic}, nil
}

// Topic — имя DLQ-топика. Метрика ep_dlq_lag (П24) берёт его отсюда:
// имя топика не хардкодится в коде метрик.
func (w *DLQWriter) Topic() string { return w.topic }

// Write — синхронная публикация: nil возвращается только после
// подтверждения брокера. Асинхронный вариант дал бы OnPoison ответ
// «ушло в DLQ» до факта доставки — событие потерялось бы при падении
// брокера между решением и записью (правило 4: отказ реальный).
// Ключ — source (пустой source допустим: null-key записи в Kafka
// легальны; причина уже несёт empty_partition_key).
func (w *DLQWriter) Write(ctx context.Context, payload []byte, cause consume.DLQCause) error {
	if cause.Reason == "" {
		return errors.New("produce: dlq reason пуст")
	}
	if cause.Err == nil {
		return fmt.Errorf("produce: dlq cause %q без исходной ошибки", cause.Reason)
	}

	rec := &kgo.Record{
		Topic: w.topic,
		Key:   []byte(cause.Source),
		Value: payload,
		Headers: []kgo.RecordHeader{
			{Key: dlqHeaderReason, Value: []byte(cause.Reason)},
			{Key: dlqHeaderSource, Value: []byte(cause.Source)},
			{Key: dlqHeaderError, Value: []byte(cause.Err.Error())},
			{Key: dlqHeaderAttempts, Value: []byte(strconv.Itoa(cause.Attempts))},
			{Key: dlqHeaderOrigTopic, Value: []byte(cause.Topic)},
			{Key: dlqHeaderPartition, Value: []byte(strconv.FormatInt(int64(cause.Partition), 10))},
			{Key: dlqHeaderOffset, Value: []byte(strconv.FormatInt(cause.Offset, 10))},
		},
	}

	if err := w.client.ProduceSync(ctx, rec).FirstErr(); err != nil {
		return fmt.Errorf("produce: dlq publish в %s: %w", w.topic, err)
	}
	return nil
}

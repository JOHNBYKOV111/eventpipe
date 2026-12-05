// dlq.go — П19: путь ядовитых событий в events.dlq.
//
// Реальная ветка декодера (П14-правка): payload с неизвестной версией
// схемы не декодируется — запись не теряется и не блокирует поток:
// она ретраится ределивери до max_retries (in-memory счётчик по адресу
// записи), затем уходит в DLQ через инжектированный DLQWriter.
//
// Правило 2 (расщепление): решение «ретрай или DLQ» — чистая логика
// PoisonQueue; фактическая публикация с заголовками-причинами —
// produce.DLQWriter против реального Kafka. Пустой ключ партиции (П14,
// fail-closed) идёт тем же трактом с причиной empty_partition_key.
//
// Fail-open/fail-closed: отказ DLQ-писателя НЕ потеряет событие —
// ошибка возвращается наверх, offset не коммитится, запись вернётся
// после восстановления Kafka (правило 4: реальный отказ). Успешный
// write в DLQ — событие зафиксировано и осознанно покидает поток.
//
// Осознанное ограничение v1: счётчик попыток in-memory — рестарт
// консюмера обнуляет счёт, poison получит ещё max_retries попыток.
// Итог не меняется (DLQ), а счёт по Redis стоил бы хопа на горячем
// пути. Глубина DLQ контролируется метрикой ep_dlq_lag (П24) —
// poison не сможет жить в топике незаметно.
package consume

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// Причины попадания в DLQ — машинные коды в заголовке dlq_reason.
// Расширять осознанно: каждая причина = реальная ветка декодера/хендлера.
const (
	// DLQReasonUnknownSchema — payload декодирован, но версия схемы
	// неизвестна декодеру v1 (реальная ветка версионного gate).
	DLQReasonUnknownSchema = "unknown_schema_version"
	// DLQReasonDecode — payload не декодируется вовсе (битый JSON,
	// отсутствующие обязательные поля).
	DLQReasonDecode = "decode_failed"
	// DLQReasonEmptyKey — пустой ключ партиции (П14, fail-closed).
	DLQReasonEmptyKey = "empty_partition_key"
)

// DLQCause — структурированная причина: писатель DLQ превращает её в
// заголовки записи events.dlq (dlq_reason, dlq_source, dlq_error,
// dlq_attempts, dlq_orig_topic, dlq_partition, dlq_offset). Тело
// записи DLQ — сырой payload без ретуши.
type DLQCause struct {
	Reason    string // один из DLQReason*
	Err       error  // исходная ошибка (в заголовок — err.Error())
	Source    string // ключ партиции исходной записи
	Topic     string // исходный топик
	Partition int32
	Offset    int64
	Attempts  int // сколько обработок сделано к моменту решения
}

// DLQWriter — шов к продюсеру DLQ. Реализация — produce (реальный
// Kafka-клиент, reuse существующего пула, без второго подключения).
// consume импортирует produce только через интерфейс — цикла нет.
type DLQWriter interface {
	Write(ctx context.Context, payload []byte, cause DLQCause) error
}

// ErrInvalidRetries — max_retries < 1: без хотя бы одной попытки
// DLQ превращается в мусорку первой же сетевой флап (fail-closed).
var ErrInvalidRetries = errors.New("consume: max_retries должно быть >= 1")

// ErrNoDLQWriter — шов пуст: poison не выгружать нельзя, событие
// застрянет в ределивери навсегда (fail-closed).
var ErrNoDLQWriter = errors.New("consume: dlq writer обязателен")

// recordKey — уникальный адрес записи в Kafka: три поля вместе
// идентифицируют попытку обработки однозначно.
type recordKey struct {
	Topic     string
	Partition int32
	Offset    int64
}

// poisonTracker — счётчик попыток по адресу записи. Мьютекс здесь —
// только путь ошибок (poison встречается на патологическом входе,
// не в hot path) — правиlo 9 соблюдено. Карта чистится: forget после
// успешной обработки и после ухода в DLQ — иначе утечка по редким
// offset'ам живёт весь процесс.
type poisonTracker struct {
	mu     sync.Mutex
	counts map[recordKey]int
}

func newPoisonTracker() *poisonTracker {
	return &poisonTracker{counts: make(map[recordKey]int)}
}

func (t *poisonTracker) inc(k recordKey) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.counts[k]++
	return t.counts[k]
}

func (t *poisonTracker) forget(k recordKey) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.counts, k)
}

// PoisonQueue — решение судьбы ядовитой записи: ретрай (redelivery той
// же записи консюмером) до max_retries, затем DLQ. Писатель инжектится
// звонящим (consumerd собирает produce-реализацию) — real-only (правило 1).
type PoisonQueue struct {
	maxRetries int
	writer     DLQWriter
	tracker    *poisonTracker
}

// NewPoisonQueue — fail-closed: без писателя и без хотя бы одной
// попытки конструирование запрещено (ErrNoDLQWriter / ErrInvalidRetries).
func NewPoisonQueue(maxRetries int, writer DLQWriter) (*PoisonQueue, error) {
	if maxRetries < 1 {
		return nil, ErrInvalidRetries
	}
	if writer == nil {
		return nil, ErrNoDLQWriter
	}
	return &PoisonQueue{
		maxRetries: maxRetries,
		writer:     writer,
		tracker:    newPoisonTracker(),
	}, nil
}

// MaxRetries — число попыток (для метрик/логов и тестов).
func (q *PoisonQueue) MaxRetries() int { return q.maxRetries }

// NewDLQCause — конструктор причины из ветки декодера: reason — один
// из DLQReason*, err — исходная ошибка (в wrapped-виде доезжает в
// заголовок dlq_error).
func NewDLQCause(reason string, err error, source, topic string, partition int32, offset int64) DLQCause {
	return DLQCause{
		Reason:    reason,
		Err:       err,
		Source:    source,
		Topic:     topic,
		Partition: partition,
		Offset:    offset,
	}
}

// OnPoison — фиксация ядовитой записи и решение её судьбы. Возврат:
//
//   - (false, nil) — ретрай: запись придёт снова при следующем poll
//     (redelivery), счётчик попыток увеличен. Поток не блокируется:
//     нормальные события батча обрабатываются дальше.
//   - (true, nil) — DLQ: достигнут порог max_retries, запись успешно
//     опубликована в events.dlq с заголовками-причинами; счётчик
//     забыт. Вызывающий обязан пропустить запись и разрешить коммит.
//   - (false, err) — отказ DLQ-писателя: ошибка наверх, offset не
//     коммитится, запись вернётся (не теряем); когда Kafka вернётся,
//     счётчик продолжит с места остановки.
//
// cause.Topic/Partition/Offset — адрес исходной записи; Attempts
// заполняется здесь (честное число сделанных попыток, не словам
// звонящего).
func (q *PoisonQueue) OnPoison(ctx context.Context, payload []byte, cause DLQCause) (bool, error) {
	key := recordKey{Topic: cause.Topic, Partition: cause.Partition, Offset: cause.Offset}
	n := q.tracker.inc(key)
	if n < q.maxRetries {
		return false, nil
	}
	cause.Attempts = n
	if err := q.writer.Write(ctx, payload, cause); err != nil {
		// Счётчик НЕ забываем: после восстановления писателя попытка
		// уйдёт в DLQ без переотсчёта с нуля.
		return false, fmt.Errorf("consume: dlq write: %w", err)
	}
	q.tracker.forget(key)
	return true, nil
}

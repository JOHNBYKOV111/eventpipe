package produce

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/johnbykov1989/eventpipe/internal/eventpipev1"
)

// MaxBatchSize — алиас на контракт v1: единственный источник правды о лимите
// батча — eventpipev1. Расхождений между границей gRPC и продюсером не бывает.
const MaxBatchSize = eventpipev1.MaxBatchSize

// ErrBatchTooLarge — алиас сентинела контракта, различим через errors.Is.
var ErrBatchTooLarge = eventpipev1.ErrBatchTooLarge

// BatchStatus — результат обработки одного события батча, по индексу входа.
// Инвариант: len(статусов) == len(входных событий), порядок сохранён.
type BatchStatus struct {
	Index int   // индекс события во входном батче
	Err   error // nil — опубликовано; ошибка валидации — rejection; иначе — ошибка продюсера
}

// Published — событие принято продюсером.
func (s BatchStatus) Published() bool { return s.Err == nil }

// PublishBatch валидирует каждое событие и публикует ТОЛЬКО валидные.
//
// Контракт:
//   - len(статусов) == len(events), порядок совпадает с порядком входа;
//   - ошибка валидации события i не влияет на публикацию остальных (per-index);
//   - невалидные события не попадают в Kafka ни в каком виде;
//   - ошибки продюсера (в т.ч. переполнение буфера при забитом брокере)
//     возвращаются в статус соответствующего индекса, без hang: каждое
//     ожидание ограничено дедлайном ctx;
//   - len(events) > MaxBatchSize — ErrBatchTooLarge, ничего не публикуется.
//
// Потокобезопасность: общего изменяемого состояния здесь нет; вся синхронизация —
// внутри клиента kgo (П4: idempotent, acks=all, ретрай-политика).
func (p *Producer) PublishBatch(
	ctx context.Context,
	source string,
	events [][]byte,
) ([]BatchStatus, error) {
	if len(events) > MaxBatchSize {
		return nil, fmt.Errorf("produce: батч из %d событий больше лимита %d: %w",
			len(events), MaxBatchSize, ErrBatchTooLarge)
	}

	statuses := make([]BatchStatus, len(events))

	// Фаза 1: валидация per-index — чистая логика, без сети и блокировок.
	// Правила те же, что на входе gRPC (П1): одни лимиты, одни ошибки.
	valid := make([]int, 0, len(events))
	for i, ev := range events {
		if err := eventpipev1.ValidateJSON(ev); err != nil {
			statuses[i] = BatchStatus{Index: i, Err: err}
			continue
		}
		valid = append(valid, i)
	}

	// Фаза 2: публикация валидных последовательно через Publish (П4).
	// kgo батчирует и конвейеризует внутри клиента; ошибки per-record
	// раскладываются по статусам однозначно.
	for _, i := range valid {
		statuses[i] = BatchStatus{Index: i, Err: p.Publish(ctx, source, eventID(events[i]), events[i])}
	}

	return statuses, nil
}

// eventID достаёт id из УЖЕ провалидированного события для заголовка
// HeaderEventID (П4). Ошибка разбора здесь невозможна: ValidateJSON
// гарантирует валидный JSON с непустым id.
func eventID(raw []byte) string {
	var ev struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(raw, &ev)
	return ev.ID
}

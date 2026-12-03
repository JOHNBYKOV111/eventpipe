// handler.go — мост consume → store (П14).
//
// Обработчик маппит декодированные события в repo.Event и батчево пишет
// их в Postgres через StoreBatcher. Хранилище приходит как шов (интерфейс),
// а не мок: в consumerd это repo.NewBatcher(pool), в e2e-тесте — реальный
// Batcher против изолированной схемы Postgres.
//
// Source приходит из Kafka-ключа записи (produce.publishGrouped кладёт
// source ключом партиции); consume извлекает его из Key и отдаёт вместе
// с событием. Происхождение события живёт на проводе, сигнатура proto не
// меняется — допущение П12 закрыто без правки v1.
package consume

import (
	"context"
	"fmt"
	"time"

	"github.com/johnbykov1989/eventpipe/internal/eventpipev1"
	"github.com/johnbykov1989/eventpipe/internal/store/repo"
)

// StoreBatcher — шов к хранилищу: минимальный контракт, который нужен
// consume-слою. Удовлетворяется repo.NewBatcher(pool) без адаптеров.
type StoreBatcher interface {
	UpsertEvents(ctx context.Context, events []repo.Event) (int64, error)
}

// NewStoreHandler возвращает Handler, который маппит события в repo.Event
// и пишет батч одним апсертом. Дубликаты (тот же source+id) — норма:
// ON CONFLICT DO NOTHING, вставленными считаются только новые строки;
// ошибка обработчика — только реальная ошибка БД.
func NewStoreHandler(store StoreBatcher) Handler {
	return func(ctx context.Context, events []Consumed) error {
		if len(events) == 0 {
			return nil
		}
		rows := make([]repo.Event, len(events))
		for i, c := range events {
			rows[i] = toRepoEvent(c.Source, c.Event)
		}
		if _, err := store.UpsertEvents(ctx, rows); err != nil {
			return fmt.Errorf("consume: upsert %d событий: %w", len(rows), err)
		}
		return nil
	}
}

// toRepoEvent — маппинг Consumed → строка хранилища. Без валидации: она
// уже в repo.UpsertEvents (source/id/type); её дублирование сдвоило бы
// ошибки на границах и дало бы расхождение текстов.
func toRepoEvent(source string, ev *eventpipev1.Event) repo.Event {
	var occurredAt *time.Time
	if ev.OccurredAt != nil {
		t := ev.OccurredAt.AsTime()
		occurredAt = &t
	}
	metadata := ev.Metadata
	if metadata == nil {
		metadata = map[string]string{}
	}
	return repo.Event{
		Source:     source,
		ID:         ev.Id,
		Type:       ev.Type,
		OccurredAt: occurredAt,
		Payload:    ev.Payload,
		Metadata:   metadata,
	}
}

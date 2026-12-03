// Package repo — запись событий в events поверх pgxpool (П12).
//
// Решение П12: INSERT … ON CONFLICT (source, id) DO NOTHING через unnest —
// один запрос на батч, атомарно, устойчив к дубликатам (внутри батча и с
// прошлых прогонов), корректен под конкурентной доставкой без внешних
// блокировок. CopyFrom с предочисткой потребовал бы staging-таблицу и
// двухфазную запись ради того же результата — не выбираем (README).
package repo

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Event — строка таблицы events, отвязанная от транспортного контракта:
// store не знает про proto. Source — атрибуция источником; вместе с ID
// образует ключ идемпотентности (UNIQUE (source, id), П11).
type Event struct {
	Source     string
	ID         string
	Type       string
	OccurredAt *time.Time // nil — метка не задана, в БД NULL
	Payload    []byte     // валидный JSON — гарантия П1
	Metadata   map[string]string
}

// Batcher — батчевая запись событий.
type Batcher struct {
	pool *pgxpool.Pool
}

// NewBatcher строит Batcher поверх пула. search_path пула определяет,
// в какую схему падает запись — так тесты изолируются run ID (правило 3).
func NewBatcher(pool *pgxpool.Pool) *Batcher {
	return &Batcher{pool: pool}
}

const upsertSQL = `
INSERT INTO events (source, id, type, occurred_at, payload, metadata)
SELECT r.source, r.id, r.type, r.occurred_at, r.payload, COALESCE(r.metadata, '{}'::jsonb)
FROM unnest(
	$1::text[],
	$2::text[],
	$3::text[],
	$4::timestamptz[],
	$5::jsonb[],
	$6::jsonb[]
) AS r (source, id, type, occurred_at, payload, metadata)
ON CONFLICT (source, id) DO NOTHING`

// UpsertEvents пишет батч одним запросом. Возвращает число реально
// вставленных строк: дубликаты (и в батче, и с прошлых прогонов)
// отсекаются ON CONFLICT и не роняют операцию.
func (b *Batcher) UpsertEvents(ctx context.Context, events []Event) (int64, error) {
	if len(events) == 0 {
		return 0, nil
	}
	n := len(events)
	sources := make([]string, n)
	ids := make([]string, n)
	types := make([]string, n)
	occurred := make([]*time.Time, n)
	payloads := make([]string, n)
	metadata := make([]map[string]string, n)
	for i, ev := range events {
		if ev.Source == "" {
			return 0, fmt.Errorf("repo: событие %d: source пуст", i)
		}
		if ev.ID == "" {
			return 0, fmt.Errorf("repo: событие %d: id пуст", i)
		}
		if ev.Type == "" {
			return 0, fmt.Errorf("repo: событие %d: type пуст", i)
		}
		sources[i] = ev.Source
		ids[i] = ev.ID
		types[i] = ev.Type
		occurred[i] = ev.OccurredAt
		payloads[i] = string(ev.Payload)
		metadata[i] = ev.Metadata
	}
	tag, err := b.pool.Exec(ctx, upsertSQL,
		sources, ids, types, occurred, payloads, metadata)
	if err != nil {
		return 0, fmt.Errorf("repo: upsert batch: %w", err)
	}
	return tag.RowsAffected(), nil
}


// П11: тест схемы первым — сверка с реальной БД через information_schema.
// Миграция 000001_events.up.sql создаёт таблицу и уникальный индекс
// (source, id) — здесь фиксируем, что в живом стенде это действительно так,
// а не только на бумаге. Изоляция — схемой с run ID (правило 3).
package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/johnbykov1989/eventpipe/internal/store"
	"github.com/johnbykov1989/eventpipe/testkit"
)

// TestSchema_EventsTable — таблица events существует в изолированной схеме
// (не в public), набор колонок и их типы совпадают с миграцией: расхождение
// ловится как дрейф схемы, а не как загадочная ошибка в рантайме.
func TestSchema_EventsTable(t *testing.T) {
	ctx := context.Background()
	pg := testkit.NewPostgres(ctx, t)
	require.NoError(t, store.MigrateUp(pg.MigrateDSN))

	wantColumns := map[string]string{
		"source":      "text",
		"id":          "text",
		"type":        "text",
		"occurred_at": "timestamp with time zone",
		"payload":     "jsonb",
		"metadata":    "jsonb",
		"created_at":  "timestamp with time zone",
	}

	rows, err := pg.Pool.Query(ctx, `
		SELECT column_name, data_type FROM information_schema.columns
		WHERE table_schema = $1 AND table_name = 'events'`, pg.Schema)
	require.NoError(t, err)
	defer rows.Close()

	got := map[string]string{}
	for rows.Next() {
		var name, dataType string
		require.NoError(t, rows.Scan(&name, &dataType))
		got[name] = dataType
	}
	require.NoError(t, rows.Err())
	require.Equal(t, wantColumns, got,
		"схема events отклонилась от миграции 000001_events.up.sql")
}

// TestSchema_UniqueIndex — индекс по (source, id) существует и уникален:
// на нём держится идемпотентность записи (П12, ON CONFLICT DO NOTHING).
// UNIQUE-констрейнт создаёт одноимённый индекс — ищем по его имени.
func TestSchema_UniqueIndex(t *testing.T) {
	ctx := context.Background()
	pg := testkit.NewPostgres(ctx, t)
	require.NoError(t, store.MigrateUp(pg.MigrateDSN))

	var indexDef string
	err := pg.Pool.QueryRow(ctx, `
		SELECT indexdef FROM pg_indexes
		WHERE schemaname = $1 AND tablename = 'events'
		  AND indexname = 'events_source_id_key'`, pg.Schema).Scan(&indexDef)
	require.NoError(t, err, "уникальный индекс events_source_id_key не найден в схеме %s", pg.Schema)
	require.Contains(t, indexDef, "UNIQUE",
		"индекс должен быть уникальным: %s", indexDef)
	require.Contains(t, indexDef, "(source, id)",
		"индекс должен покрывать ровно (source, id): %s", indexDef)
}

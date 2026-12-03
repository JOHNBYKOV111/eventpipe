// П10: тест первым — идемпотентность миграций. Против реального Postgres
// (TEST_POSTGRES_DSN), изоляция — схемой с run ID (правило 3).
// Пакет store_test (внешний): testkit не порождает цикл импортов.
package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/johnbykov1989/eventpipe/internal/store"
	"github.com/johnbykov1989/eventpipe/testkit"
)

// TestMigrations_Idempotent — миграции применяются дважды подряд без
// ошибки; таблица обязана оказаться в изолированной схеме, а не в public:
// если search_path не доехал до migrate, изоляция сломана — тест это ловит.
func TestMigrations_Idempotent(t *testing.T) {
	ctx := context.Background()
	pg := testkit.NewPostgres(ctx, t)

	require.NoError(t, store.MigrateUp(pg.MigrateDSN), "первое применение миграций")
	require.NoError(t, store.MigrateUp(pg.MigrateDSN), "второе применение: идемпотентность нарушена")

	var n int
	err := pg.Pool.QueryRow(ctx, `
		SELECT count(*) FROM information_schema.tables
		WHERE table_schema = $1 AND table_name = 'events'`, pg.Schema).Scan(&n)
	require.NoError(t, err)
	require.Equal(t, 1, n, "таблица events должна быть в схеме %s", pg.Schema)
}

// TestNewPool_RejectsMigrateDSN — pgx5:// в пул не проходит (правило П10),
// ошибка до сети: пул не подключается, соединений не открывает.
func TestNewPool_RejectsMigrateDSN(t *testing.T) {
	_, err := store.NewPool(context.Background(),
		"pgx5://postgres:postgres@localhost:55432/eventpipe?sslmode=disable", 5)
	require.ErrorIs(t, err, store.ErrWrongDSN)
}

// TestNewPool_Connects — пул по postgres:// жив: Ping против реального
// Postgres, MaxConns применён без ошибки парсинга.
func TestNewPool_Connects(t *testing.T) {
	ctx := context.Background()
	pg := testkit.NewPostgres(ctx, t)

	require.NoError(t, store.MigrateUp(pg.MigrateDSN))
	pool, err := store.NewPool(ctx, pg.DSN, 5)
	require.NoError(t, err)
	defer pool.Close()
	require.NoError(t, pool.Ping(ctx))
}

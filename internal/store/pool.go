// pool.go — пул соединений pgx v5 (П10): только native API pgxpool.Pool,
// без стандартной обёртки sql.DB. DSN — только postgres://...; pgx5:// —
// ошибка сразу (fail-fast), а не тихая подмена потребителя.
package store

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

// NewPool открывает пул соединений pgx v5. maxConns <= 0 оставляет
// pgxpool-дефолт. Константы dsnMigrate и ErrWrongDSN живут в migrate.go —
// один источник истины на схему DSN.
func NewPool(ctx context.Context, dsn string, maxConns int) (*pgxpool.Pool, error) {
	if strings.HasPrefix(dsn, dsnMigrate) {
		return nil, fmt.Errorf("%w: pgx5:// — DSN для миграций; пул открывается по postgres://", ErrWrongDSN)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("store: pgxpool.ParseConfig: %w", err)
	}
	if maxConns > 0 {
		// Размер пула соединений — конфигурационный параметр, а не
		// вычисленное значение: переполнение int32 в реальных конфигурациях
		// недостижимо (pgxpool сам режет разумными потолками), gosec шумит.
		cfg.MaxConns = int32(maxConns) //nolint:gosec // размер пула, практически << MaxInt32
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("store: pgxpool: %w", err)
	}
	return pool, nil
}

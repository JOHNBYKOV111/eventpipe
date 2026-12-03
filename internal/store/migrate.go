// migrate.go — применение миграций (П10).
//
// Драйвер database/pgx/v5 у golang-migrate зарегистрирован как схема
// pgx5:// и тянет за собой только pgx v5 (stdlib), а не стандартный
// драйвер sql.DB + lib/pq — поэтому DSN для миграций помечается pgx5://,
// а postgres:// конвертируется здесь, а не вручную по месту вызова
// (правило П10). Обёртка sql.DB в internal/store не вводится нигде.
package store

import (
	"embed"
	"errors"
	"fmt"
	"strings"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/pgx/v5" // регистрация схемы pgx5://
	"github.com/golang-migrate/migrate/v4/source/iofs"
)

// migrationsFS — SQL миграций зашит в бинарник: у сервисов один артефакт,
// версия схемы всегда совпадает с версией кода.
//
//go:embed migrations/*.sql
var migrationsFS embed.FS

const (
	dsnPool    = "postgres://"
	dsnMigrate = "pgx5://"
)

// ErrWrongDSN — DSN передан не по назначению: pgx5:// не для пула,
// миграции не по postgres:// без конвертации.
var ErrWrongDSN = errors.New("store: DSN передан не тому потребителю")

// MigrateUp применяет миграции из migrations/ (embedded) по DSN вида
// pgx5://...; postgres:// конвертируется здесь. Идемпотентно: повторный
// вызов — ErrNoChange, без ошибки.
func MigrateUp(dsn string) error {
	if !strings.HasPrefix(dsn, dsnMigrate) {
		if !strings.HasPrefix(dsn, dsnPool) {
			return fmt.Errorf("%w: миграции ожидают pgx5:// или postgres://, получено %q", ErrWrongDSN, dsnPrefix(dsn))
		}
		dsn = dsnMigrate + strings.TrimPrefix(dsn, dsnPool)
	}
	src, err := iofs.New(migrationsFS, "migrations")
	if err != nil {
		return fmt.Errorf("store: embed migrations: %w", err)
	}
	m, err := migrate.NewWithSourceInstance("iofs", src, dsn)
	if err != nil {
		return fmt.Errorf("store: migrate: %w", err)
	}
	defer m.Close() //nolint:errcheck // закрытие после Up; ошибка Up уже описана выше
	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return fmt.Errorf("store: migrate up: %w", err)
	}
	return nil
}

func dsnPrefix(dsn string) string {
	if i := strings.Index(dsn, "://"); i > 0 {
		return dsn[:i+3]
	}
	return dsn
}

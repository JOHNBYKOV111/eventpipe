// Package testkit — тестовая инфраструктура real-only (правила 3/4/6
// AGENTS.md). postgres.go — реальный Postgres: DSN из TEST_POSTGRES_DSN
// либо дефолт compose-стенда; изолированная схема с run ID на каждую
// тест-сессию, чистка за собой.
package testkit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// defaultDSN — дефолт compose-стенда, совпадает с
// config.Default().Postgres.DSN. Если Postgres не поднят, реальный dial
// даст понятную ошибку подключения — как у Kafka-тестов ingest, без
// отдельного guard'а.
//
//nolint:gosec // G101: это не секрет — публичный дефолт локального тестового стенда из docker-compose, в CI те же значения
const defaultDSN = "postgres://postgres:postgres@localhost:55432/eventpipe?sslmode=disable"

// Postgres — дескриптор изолированного Postgres-стенда тест-сессии.
type Postgres struct {
	// Pool — pgxpool, у каждого соединения search_path = Schema.
	Pool *pgxpool.Pool
	// Schema — имя изолированной схемы (run ID).
	Schema string
	// DSN — исходный TEST_POSTGRES_DSN (или дефолт) без search_path.
	DSN string
	// MigrateDSN — DSN с options=-csearch_path=Schema: golang-migrate
	// (pgx5://) кладёт schema_migrations и таблицы в изолированную схему.
	MigrateDSN string
}

// NewPostgres создаёт схему с run ID, пул с search_path и возвращает
// дескриптор. Cleanup: закрыть пул, DROP SCHEMA CASCADE.
func NewPostgres(ctx context.Context, t *testing.T) *Postgres {
	t.Helper()
	base := os.Getenv("TEST_POSTGRES_DSN")
	if base == "" {
		base = defaultDSN
	}
	schema := "ep_" + randHex(8)

	// Схема создаётся до пула: AfterConnect выставляет search_path, и
	// до её существования соединение не установится.
	conn, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatalf("testkit: postgres connect: %v", err)
	}
	if _, err := conn.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{schema}.Sanitize()); err != nil {
		_ = conn.Close(ctx)
		t.Fatalf("testkit: create schema %s: %v", schema, err)
	}
	if err := conn.Close(ctx); err != nil {
		t.Fatalf("testkit: close bootstrap conn: %v", err)
	}

	cfg, err := pgxpool.ParseConfig(base)
	if err != nil {
		t.Fatalf("testkit: pgxpool.ParseConfig: %v", err)
	}
	cfg.AfterConnect = func(ctx context.Context, c *pgx.Conn) error {
		_, err := c.Exec(ctx, "SET search_path TO "+pgx.Identifier{schema}.Sanitize())
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("testkit: pgxpool: %v", err)
	}

	pg := &Postgres{
		Pool:       pool,
		Schema:     schema,
		DSN:        base,
		MigrateDSN: withSearchPath(base, schema),
	}
	t.Cleanup(func() {
		pool.Close()
		c, err := pgx.Connect(context.Background(), base)
		if err != nil {
			return // окружение умирает вместе с процессом — не шумим
		}
		_, _ = c.Exec(context.Background(),
			"DROP SCHEMA IF EXISTS "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
		_ = c.Close(context.Background())
	})
	return pg
}

// withSearchPath добавляет к DSN libpq-параметр options с search_path.
// Схема — hex, символ '=' кодируем как %3D (значение в URL-запросе).
func withSearchPath(dsn, schema string) string {
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	return dsn + sep + "options=-csearch_path%3D" + schema
}

// randHex — короткий уникальный суффикс для схемы (правило 3: run ID).
func randHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		// crypto/rand — фатально: без него изоляция невозможна.
		panic(fmt.Sprintf("testkit: crypto/rand: %v", err))
	}
	return hex.EncodeToString(b)
}

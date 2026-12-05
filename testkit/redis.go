// redis.go — реальный Redis для real-only тестов (П16). Адрес из
// TEST_REDIS_ADDR / EVENTPIPE_REDIS_ADDR / REDIS_ADDR, fallback —
// дефолт compose-стенда. Клиент живёт до конца теста (cleanup закрывает);
// ключи тесты изолируют префиксом с run ID — TTL в 100 мс подчищает сам.
package testkit

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// RedisAddr — адрес Redis для тестов, по конвенции KafkaBrokers.
func RedisAddr(t *testing.T) string {
	t.Helper()
	for _, key := range []string{"TEST_REDIS_ADDR", "EVENTPIPE_REDIS_ADDR", "REDIS_ADDR"} {
		if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
			return raw
		}
	}
	return "localhost:6379"
}

// NewRedis — живой клиент реального Redis: fail-fast на недоступный
// сервер (правило 4), закрытие в t.Cleanup. Ключи изоляции — на тестах.
func NewRedis(ctx context.Context, t *testing.T) *redis.Client {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: RedisAddr(t)})
	pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	require.NoError(t, rdb.Ping(pctx).Err(), "redis недоступен по %s", RedisAddr(t))
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

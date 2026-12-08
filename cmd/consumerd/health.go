package main

// П26: адаптеры Checker для health-матрицы consumerd.
// kafkaCheck — реальный ping кластера через kgo (тот же механизм, что и
// produce.Producer.Ping — метаданные); redisCheck — реальный PING Redis.
// Семантика П17: деградация Redis не останавливает обработку (fail-open),
// но состояние зависимости видно в /healthz.

import (
	"context"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
)

type kafkaCheck struct{ cl *kgo.Client }

func (c kafkaCheck) Ping(ctx context.Context) error {
	return c.cl.Ping(ctx)
}

type redisCheck struct{ r *redis.Client }

func (c redisCheck) Ping(ctx context.Context) error {
	return c.r.Ping(ctx).Err()
}

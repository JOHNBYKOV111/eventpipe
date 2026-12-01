package retry

import (
	"context"
	"math/rand"
	"time"
)

// Backoff — экспоненциальный бэкап с джиттером.
// Attempts принадлежит вызывающему ретрай-циклу: Backoff только считает,
// сколько ждать перед попыткой с данным номером.
type Backoff struct {
	Attempts uint
	Base     time.Duration
	Max      time.Duration
	Jitter   float64    // 0 — без джиттера; 0.3 — ±30%
	Rand     *rand.Rand // nil — без джиттера
}

// Next возвращает длительность ожидания перед попыткой attempt:
// min(Base * 2^attempt, Max), затем умножается на коэффициент из
// [1-Jitter; 1+Jitter], если задан Rand.
func (b *Backoff) Next(attempt uint) time.Duration {
	d := b.Base
	for shift := uint(0); shift < attempt; shift++ {
		if d >= b.Max {
			break
		}
		if d > b.Max/2 { // защита от переполнения: удвоим только если влезает
			d = b.Max
			break
		}
		d *= 2
	}
	if d > b.Max {
		d = b.Max
	}

	if b.Rand != nil && b.Jitter > 0 {
		j := 1 - b.Jitter + b.Rand.Float64()*2*b.Jitter // [1-J; 1+J]
		d = time.Duration(float64(d) * j)
		if d < 0 {
			d = 0
		}
		if d > b.Max {
			d = b.Max
		}
	}
	return d
}

// Wait спит по таймеру Next(attempt), уважая отмену контекста.
// Возвращает nil после сна или ctx.Err(), если контекст умер раньше.
func (b *Backoff) Wait(ctx context.Context, attempt uint) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	timer := time.NewTimer(b.Next(attempt))
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

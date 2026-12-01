package retry

import (
	"context"
	"errors"
	"math/rand"
	"testing"
	"time"
)

// Next: экспоненциальный рост Base * 2^attempt с потолком Max.
func TestNext_ExponentialGrowthAndCap(t *testing.T) {
	b := &Backoff{Attempts: 5, Base: 100 * time.Millisecond, Max: 400 * time.Millisecond}
	cases := []struct {
		attempt uint
		want    time.Duration
	}{
		{0, 100 * time.Millisecond},
		{1, 200 * time.Millisecond},
		{2, 400 * time.Millisecond},
		{3, 400 * time.Millisecond}, // потолок
		{9, 400 * time.Millisecond},
		{100, 400 * time.Millisecond}, // нет переполнения на больших attempt
	}
	for _, c := range cases {
		if got := b.Next(c.attempt); got != c.want {
			t.Fatalf("attempt=%d: got=%v want=%v", c.attempt, got, c.want)
		}
	}
}

// Next: джиттер держит результат внутри [1-Jitter; 1+Jitter] от базы,
// которая сама экспоненциально растёт с attempt.
func TestNext_JitterBounds(t *testing.T) {
	const (
		base = time.Second
		max  = 10 * time.Second
	)
	b := &Backoff{
		Attempts: 5,
		Base:     base,
		Max:      max,
		Jitter:   0.3,
		Rand:     rand.New(rand.NewSource(1)), //nolint:gosec // детерминированный seed для теста
	}
	for attempt := uint(0); attempt < 10; attempt++ {
		// Рост без джиттера: min(Base * 2^attempt, Max).
		growth := base
		for shift := uint(0); shift < attempt; shift++ {
			growth = min(growth*2, max)
		}

		lo := time.Duration(float64(growth) * 0.7)
		hi := time.Duration(float64(growth) * 1.3)
		if hi > max {
			hi = max
		}

		got := b.Next(attempt)
		if got < lo || got > hi {
			t.Fatalf("attempt=%d: %v вне границ [%v; %v]", attempt, got, lo, hi)
		}
	}
}

// Next: джиттер не пробивает потолок Max сверху.
func TestNext_JitterRespectsMax(t *testing.T) {
	b := &Backoff{
		Attempts: 5,
		Base:     time.Second,
		Max:      time.Second,
		Jitter:   0.5,
		Rand:     rand.New(rand.NewSource(7)), //nolint:gosec // детерминированный seed для теста
	}
	for i := 0; i < 100; i++ {
		if got := b.Next(0); got > time.Second {
			t.Fatalf("итерация %d: %v превышает Max=%v", i, got, time.Second)
		}
	}
}

// Next: детерминированность — один и тот же seed даёт одну и ту же последовательность.
func TestNext_JitterDeterministic(t *testing.T) {
	run := func() []time.Duration {
		b := &Backoff{
			Attempts: 5,
			Base:     time.Second,
			Max:      10 * time.Second,
			Jitter:   0.3,
			Rand:     rand.New(rand.NewSource(42)), //nolint:gosec // детерминированный seed для теста
		}
		out := make([]time.Duration, 0, 5)
		for attempt := uint(0); attempt < 5; attempt++ {
			out = append(out, b.Next(attempt))
		}
		return out
	}
	a, c := run(), run()
	for i := range a {
		if a[i] != c[i] {
			t.Fatalf("последовательности разошлись на шаге %d: %v != %v", i, a[i], c[i])
		}
	}
}

// Next: nil Rand — без джиттера, точные значения, без паники.
func TestNext_NilRandNoPanic(t *testing.T) {
	b := &Backoff{Attempts: 3, Base: time.Millisecond, Max: time.Millisecond}
	if got := b.Next(0); got != time.Millisecond {
		t.Fatalf("ожидается точное значение без джиттера при nil Rand, получено %v", got)
	}
}

// Next: Rand задан, но Jitter=0 — тоже без джиттера.
func TestNext_ZeroJitterIgnored(t *testing.T) {
	b := &Backoff{
		Attempts: 3,
		Base:     100 * time.Millisecond,
		Max:      time.Second,
		Jitter:   0,
		Rand:     rand.New(rand.NewSource(1)), //nolint:gosec // детерминированный seed для теста
	}
	for attempt := uint(0); attempt < 4; attempt++ {
		want := min(100*time.Millisecond<<attempt, time.Second)
		if got := b.Next(attempt); got != want {
			t.Fatalf("attempt=%d: got=%v want=%v (Jitter=0 не должен влиять)", attempt, got, want)
		}
	}
}

// Wait: спит по Next(attempt) и возвращает nil, если контекст жив.
func TestWait_SleepsAndReturnsNil(t *testing.T) {
	b := &Backoff{Attempts: 3, Base: 20 * time.Millisecond, Max: 20 * time.Millisecond}
	start := time.Now()
	if err := b.Wait(context.Background(), 0); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 10*time.Millisecond {
		t.Fatalf("Wait вернулся слишком рано: %v", elapsed)
	}
}

// Wait: отменённый контекст — немедленный ctx.Err() без сна.
func TestWait_CancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	b := &Backoff{Attempts: 3, Base: time.Hour, Max: time.Hour}
	start := time.Now()
	if err := b.Wait(ctx, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("ожидается context.Canceled, получено: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Wait завис на отменённом контексте: %v", elapsed)
	}
}

// Wait: контекст отменяется посреди сна — возврат ctx.Err() без досиживания.
func TestWait_ContextCancelledMidSleep(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	b := &Backoff{Attempts: 3, Base: 5 * time.Second, Max: 5 * time.Second}
	start := time.Now()
	if err := b.Wait(ctx, 0); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ожидается context.DeadlineExceeded, получено: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Wait дожидался полного сна: %v", elapsed)
	}
}

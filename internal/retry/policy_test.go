package retry

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

var errTransient = errors.New("транзиентная ошибка")
var errFatal = errors.New("фатальная ошибка")

func isRetriableErr(err error) bool {
	return errors.Is(err, errTransient)
}

func newTestPolicy(t *testing.T, attempts uint, base time.Duration, classify func(error) bool) *Policy {
	t.Helper()
	b := &Backoff{Attempts: attempts, Base: base, Max: base * 4}
	p, err := NewPolicy(b, classify)
	if err != nil {
		t.Fatalf("NewPolicy: %v", err)
	}
	return p
}

// NewPolicy: невалидная конфигурация — ошибка, не молчаливое деградирование.
func TestNewPolicy_FailClosed(t *testing.T) {
	cases := []struct {
		name    string
		backoff *Backoff
	}{
		{"nil backoff", nil},
		{"zero attempts", &Backoff{Attempts: 0, Base: time.Millisecond, Max: time.Millisecond}},
		{"zero base", &Backoff{Attempts: 3, Base: 0, Max: time.Second}},
		{"max меньше base", &Backoff{Attempts: 3, Base: time.Second, Max: time.Millisecond}},
	}
	for _, c := range cases {
		if _, err := NewPolicy(c.backoff, nil); err == nil {
			t.Fatalf("%s: ожидается ошибка", c.name)
		}
	}
}

// Do: успех с первой попытки — op вызван ровно один раз.
func TestDo_FirstTrySuccess(t *testing.T) {
	p := newTestPolicy(t, 3, time.Millisecond, isRetriableErr)
	calls := 0
	if err := p.Do(context.Background(), func() error {
		calls++
		return nil
	}); err != nil {
		t.Fatalf("Do: %v", err)
	}
	if calls != 1 {
		t.Fatalf("op вызван %d раз, ожидается 1", calls)
	}
}

// Do: ретраибельные ошибки — повтор до успеха.
func TestDo_RetriesThenSucceeds(t *testing.T) {
	p := newTestPolicy(t, 3, time.Millisecond, isRetriableErr)
	calls := 0
	err := p.Do(context.Background(), func() error {
		calls++
		if calls < 3 {
			return errTransient
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if calls != 3 {
		t.Fatalf("op вызван %d раз, ожидается 3", calls)
	}
}

// Do: неретраибельная ошибка — немедленный возврат без повторов.
func TestDo_NonRetriableImmediate(t *testing.T) {
	p := newTestPolicy(t, 5, time.Millisecond, isRetriableErr)
	calls := 0
	err := p.Do(context.Background(), func() error {
		calls++
		return errFatal
	})
	if !errors.Is(err, errFatal) {
		t.Fatalf("ожидается errFatal, получено: %v", err)
	}
	if calls != 1 {
		t.Fatalf("op вызван %d раз, ожидается 1 (неретраибельная ошибка)", calls)
	}
}

// Do: исчерпание попыток — последняя ошибка наружу.
func TestDo_Exhaustion(t *testing.T) {
	p := newTestPolicy(t, 3, time.Millisecond, isRetriableErr)
	calls := 0
	err := p.Do(context.Background(), func() error {
		calls++
		return errTransient
	})
	if !errors.Is(err, errTransient) {
		t.Fatalf("ожидается errTransient, получено: %v", err)
	}
	if calls != 3 {
		t.Fatalf("op вызван %d раз, ожидается ровно Attempts=3", calls)
	}
}

// Do: обёрнутая через %w ошибка распознаётся классификатором.
func TestDo_WrappedErrorClassified(t *testing.T) {
	p := newTestPolicy(t, 2, time.Millisecond, isRetriableErr)
	calls := 0
	err := p.Do(context.Background(), func() error {
		calls++
		if calls == 1 {
			return fmt.Errorf("publish: %w", errTransient)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if calls != 2 {
		t.Fatalf("wrapped-ошибка не распознана: op вызван %d раз", calls)
	}
}

// Do: дедлайн контекста истекает во время сна — context.DeadlineExceeded
// вместо последней ошибки op, за ограниченное время (не hang).
func TestDo_ContextDeadlineDuringSleep(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()

	p := newTestPolicy(t, 3, 100*time.Millisecond, isRetriableErr) // сон дольше дедлайна
	calls := 0
	start := time.Now()
	err := p.Do(ctx, func() error {
		calls++
		return errTransient
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ожидается context.DeadlineExceeded, получено: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Do завис: %v", elapsed)
	}
	if calls != 1 {
		t.Fatalf("op вызван %d раз, ожидается 1 (второй сон не начался)", calls)
	}
}

// Do: контекст отменён ДО вызова — op не выполняется вовсе.
func TestDo_ContextCancelledBeforeStart(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	p := newTestPolicy(t, 3, time.Millisecond, isRetriableErr)
	calls := 0
	err := p.Do(ctx, func() error {
		calls++
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ожидается context.Canceled, получено: %v", err)
	}
	if calls != 0 {
		t.Fatalf("op не должен был выполниться, вызван %d раз", calls)
	}
}

// Do: context.Canceled из самой op не ретраится — контекст мёртв.
func TestDo_ContextErrorFromOpNotRetried(t *testing.T) {
	p := newTestPolicy(t, 5, time.Millisecond, isRetriableErr)
	calls := 0
	err := p.Do(context.Background(), func() error {
		calls++
		return context.Canceled
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ожидается context.Canceled, получено: %v", err)
	}
	if calls != 1 {
		t.Fatalf("op вызван %d раз, ожидается 1 (ошибка контекста не ретраится)", calls)
	}
}

// Do: nil-классификатор — ретраится всё, кроме ошибок контекста.
func TestDo_NilClassifierRetriesEverything(t *testing.T) {
	p := newTestPolicy(t, 3, time.Millisecond, nil)
	calls := 0
	err := p.Do(context.Background(), func() error {
		calls++
		return errFatal
	})
	if !errors.Is(err, errFatal) {
		t.Fatalf("ожидается errFatal, получено: %v", err)
	}
	if calls != 3 {
		t.Fatalf("op вызван %d раз, ожидается 3", calls)
	}
}

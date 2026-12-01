package retry

import (
	"context"
	"errors"
	"fmt"
)

// Policy — ретрай-цикл поверх Backoff: выполняет op, классифицирует ошибку
// и решает, повторять ли попытку. Policy не знает про Kafka и сеть:
// классификатор ошибок инжектится снаружи (в produce передадим сетевой).
type Policy struct {
	backoff     *Backoff
	isRetriable func(error) bool // nil — ретраится всё, кроме ошибок контекста
}

// NewPolicy собирает политику. Fail-closed: при невалидной конфигурации
// возвращаем ошибку сразу, а не молча ретраим бесконечно.
func NewPolicy(b *Backoff, isRetriable func(error) bool) (*Policy, error) {
	switch {
	case b == nil:
		return nil, fmt.Errorf("retry: backoff не задан")
	case b.Attempts == 0:
		return nil, fmt.Errorf("retry: attempts=0 — политика не сделает ни одной повторной попытки")
	case b.Base <= 0:
		return nil, fmt.Errorf("retry: base interval должен быть положительным, получено %v", b.Base)
	case b.Max < b.Base:
		return nil, fmt.Errorf("retry: max interval (%v) меньше base (%v)", b.Max, b.Base)
	}
	return &Policy{backoff: b, isRetriable: isRetriable}, nil
}

// Do выполняет op с ретраями. Возвращает:
//   - nil — успех;
//   - последнюю ошибку op — если попытки исчерпаны или ошибка не ретраибельна;
//   - ctx.Err() — если контекст умер во время сна между попытками.
//
// Ошибки контекста (Canceled, DeadlineExceeded), вернувшиеся из самой op,
// ретраю не подлежат — контекст уже мёртв, повторять бессмысленно.
func (p *Policy) Do(ctx context.Context, op func() error) error {
	classify := p.isRetriable
	if classify == nil {
		classify = func(error) bool { return true }
	}

	var attempt uint // потраченные попытки (0 — ещё ни одной)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		err := op()
		if err == nil {
			return nil
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}

		attempt++
		if attempt >= p.backoff.Attempts || !classify(err) {
			return err
		}

		if werr := p.backoff.Wait(ctx, attempt-1); werr != nil {
			return werr
		}
	}
}

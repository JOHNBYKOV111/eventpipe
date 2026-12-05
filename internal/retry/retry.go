// Package retry — чистая логика ретраев (П18): экспоненциальный backoff
// с джиттером и оболочка с реальными паузами.
//
// Правило 2 (расщепление): формула NextBackoff — чистая функция от
// (политика, номер попытки, источник случайности); паузы и отмена ctx —
// только в Run. Правило 9: источник джиттера по умолчанию —
// конкурентобезопасный пакетный rand (несколько горутин не гонятся за
// личным *rand.Rand); инъекция *rand.Rand с фиксированным сидом — для
// детерминированных юнит-тестов формулы. Synctest-часы — после Go 1.28
// (П36); до тех пор паузы реальны, короткие в тестах.
package retry

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"time"
)

// Policy — ретрай-политика: число попыток, база экспоненты, потолок
// паузы и доля джиттера (замена П5-Backoff; единый API П18).
//
// Семантика (унаследована из П5):
//   - Attempts — всего попыток, включая первую (>= 1);
//   - InitialBackoff — база экспоненты: пауза n-й повторной попытки —
//     InitialBackoff * 2^(n-1), с потолком MaxBackoff;
//   - Jitter — доля отклонения от базы: 0.3 значит [0.7x; 1.3x].
//     Джиттер разбивает одновременные ретраи конкурентных горутин —
//     без него весь поток бьёт в Kafka синхронно на каждой попытке.
//   - 0 <= Jitter < 1: >= 1 убило бы монотонность роста, < 0 — вне
//     диапазона.
type Policy struct {
	Attempts       int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	Jitter         float64

	// jitterSource — источник случайности [0;1). nil — пакетный rand
	// (конкурентобезопасный, для продакшна и интеграционных тестов);
	// инъекция rand.New(rand.NewSource(seed)) — для детерминированных
	// юнит-тестов формулы.
	jitterSource func() float64
}

// NewPolicy — политика с пакетным источником джиттера.
func NewPolicy(attempts int, initial, max time.Duration, jitter float64) Policy {
	return Policy{
		Attempts:       attempts,
		InitialBackoff: initial,
		MaxBackoff:     max,
		Jitter:         jitter,
	}
}

// NewPolicyWithRand — политика с детерминированным источником джиттера:
// юнит-тесты формулы фиксируют сид и проверяют границы допуска; две
// политики с одинаковым сидом дают идентичные последовательности пауз.
func NewPolicyWithRand(attempts int, initial, max time.Duration, jitter float64, rnd *rand.Rand) Policy {
	p := NewPolicy(attempts, initial, max, jitter)
	p.jitterSource = rnd.Float64
	return p
}

// Validate — инварианты политики, которые не выражаются сигнатурой:
// зеркалит config.Validate (правило: одни и те же проверки, а не два
// расходящихся списка). Возвращает все проблемы сразу. Fail-closed:
// невалидная политика не делает ни одной попытки.
func (p Policy) Validate() error {
	var errs []error
	if p.Attempts < 1 {
		errs = append(errs, fmt.Errorf("attempts = %d, ожидалось >= 1", p.Attempts))
	}
	if p.InitialBackoff <= 0 || p.MaxBackoff < p.InitialBackoff {
		errs = append(errs, fmt.Errorf("требуется 0 < initial_backoff <= max_backoff (got initial=%v max=%v)",
			p.InitialBackoff, p.MaxBackoff))
	}
	if p.Jitter < 0 || p.Jitter >= 1 {
		errs = append(errs, fmt.Errorf("jitter = %v, ожидалось в диапазоне [0; 1)", p.Jitter))
	}
	if len(errs) == 0 {
		return nil
	}
	return fmt.Errorf("retry: политика невалидна: %w", errors.Join(errs...))
}

// NextBackoff — пауза перед attempt-й повторной попыткой (attempt
// нумеруется с 1: NextBackoff(1) — пауза после первой неудачи; эквивалент
// П5-Next(0)). Экспонента: InitialBackoff << (attempt-1) с потолком
// MaxBackoff; переполнение сдвига гасится потолком. Джиттер умножает
// базу на фактор из [1-Jitter; 1+Jitter); итог капается потолком —
// семантика П5 (Max — потолок одного ожидания даже с джиттером).
func (p Policy) NextBackoff(attempt int) time.Duration {
	if attempt < 1 {
		return p.InitialBackoff
	}
	shift := uint(attempt - 1) //nolint:gosec // attempt ограничен Attempts, сдвиг контролируем
	base := p.InitialBackoff
	if shift >= 63 || base > p.MaxBackoff>>shift {
		base = p.MaxBackoff
	} else {
		base <<= shift
	}
	if base > p.MaxBackoff {
		base = p.MaxBackoff
	}
	if p.Jitter <= 0 {
		return base
	}
	d := time.Duration(float64(base) * (1 - p.Jitter + 2*p.Jitter*p.nextJitter()))
	if d < 0 {
		d = 0
	}
	if d > p.MaxBackoff {
		d = p.MaxBackoff
	}
	return d
}

// nextJitter — безопасный вызов источника джиттера.
func (p Policy) nextJitter() float64 {
	if p.jitterSource != nil {
		return p.jitterSource()
	}
	return rand.Float64() //nolint:gosec // джиттер ретраев: разбивка стада, не секреты — крипто-стойкость не нужна
}

// Run — оболочка с реальными паузами и отменой ctx (замена П5-Do;
// правило 5: время реальное, synctest-часы — после Go 1.28, П36).
// op вызывается до Attempts раз; ретраются только ошибки, для которых
// retriable вернул true (классификатор инжектится звонящим — produce
// передаёт сетевой; nil — ретраится всё). Пауза между попытками —
// NextBackoff; отмена ctx во время паузы прерывает цикл немедленно.
//
// Ошибки контекста не ретраются никогда, даже если классификатор считает
// иначе (семантика П5: контекст мёртв — повторять бессмысленно). Ошибки
// контекста возвращаются сырыми (errors.Is различает Canceled и
// DeadlineExceeded), исчерпание попыток — wrapped с последней ошибкой.
//
// Возврат: nil — успех; исходная ошибка — неретрабильная или ошибка
// контекста; wrapped «исчерпаны попытки (N)» — все Attempts неудачны.
func (p Policy) Run(ctx context.Context, op func() error, retriable func(error) bool) error {
	if err := p.Validate(); err != nil {
		return err
	}
	for attempt := 1; attempt <= p.Attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err // сырая: различима errors.Is (семантика П5)
		}
		err := op()
		if err == nil {
			return nil
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err // не ретраится никогда, даже вопреки классификатору
		}
		if attempt == p.Attempts {
			return fmt.Errorf("retry: исчерпаны попытки (%d): %w", p.Attempts, err)
		}
		if retriable != nil && !retriable(err) {
			return err
		}
		if err := waitPause(ctx, p.NextBackoff(attempt)); err != nil {
			return err
		}
	}
	return errors.New("retry: недостижимая ветка цикла") // страховка компилятора
}

// waitPause — реальная пауза с отменой по ctx (замена П5-Wait); сырая
// ctx.Err() при отмене.
func waitPause(ctx context.Context, pause time.Duration) error {
	if pause <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(pause)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

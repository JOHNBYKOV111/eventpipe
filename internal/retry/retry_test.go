// retry_test.go — П18: юнит-тесты чистой формулы ретраев и оболочки Run.
//
// Детерминированный джиттер (инъекция rand.New(rand.NewSource(seed))):
// границы допуска и воспроизводимость последовательности проверяются
// без случайных провалов. Оболочка Run — на реальном времени (правило 5;
// synctest придёт с Go 1.28, П36) с короткими интервалами тестового
// конфига (10–50 мс) и замерами, сверяемыми с формулой.
//
// Перенесено из старых backoff_test/policy_test (П5) 1:1 с сохранением
// семантики: потолок 400ms, кап джиттера по Max, nil/zero-джиттер,
// waitPause-паузы и отмена, wrapped-классификация, дедлайн во сне,
// контекстная ошибка из op не ретраится.
package retry

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestNextBackoff_ExponentialNoJitter — экспонента без джиттера:
// удвоение от базы, монотонный рост, потолок MaxBackoff, attempt < 1 —
// база.
func TestNextBackoff_ExponentialNoJitter(t *testing.T) {
	t.Parallel()

	p := NewPolicy(5, 100*time.Millisecond, 2*time.Second, 0)

	require.Equal(t, 100*time.Millisecond, p.NextBackoff(1))
	require.Equal(t, 200*time.Millisecond, p.NextBackoff(2))
	require.Equal(t, 400*time.Millisecond, p.NextBackoff(3))
	require.Equal(t, 800*time.Millisecond, p.NextBackoff(4))
	require.Equal(t, 1600*time.Millisecond, p.NextBackoff(5))

	// Потолок: экспонента упёрлась в MaxBackoff.
	require.Equal(t, 2*time.Second, p.NextBackoff(6))
	require.Equal(t, 2*time.Second, p.NextBackoff(10))

	// attempt < 1 — защитное поведение: база, не паника.
	require.Equal(t, 100*time.Millisecond, p.NextBackoff(0))
	require.Equal(t, 100*time.Millisecond, p.NextBackoff(-3))
}

// TestNextBackoff_GrowthAndCapSmall — компактный кейс П5: Base 100ms,
// Max 400ms — потолок с третьей попытки; большие attempt не переполняются.
func TestNextBackoff_GrowthAndCapSmall(t *testing.T) {
	t.Parallel()

	p := NewPolicy(5, 100*time.Millisecond, 400*time.Millisecond, 0)
	require.Equal(t, 100*time.Millisecond, p.NextBackoff(1))
	require.Equal(t, 200*time.Millisecond, p.NextBackoff(2))
	require.Equal(t, 400*time.Millisecond, p.NextBackoff(3))
	require.Equal(t, 400*time.Millisecond, p.NextBackoff(4)) // потолок
	require.Equal(t, 400*time.Millisecond, p.NextBackoff(10))
	require.Equal(t, 400*time.Millisecond, p.NextBackoff(101)) // нет переполнения
}

// TestNextBackoff_OverflowCappedToMax — переполнение сдвига гасится
// потолком без паники: attempt=100 при base=100ms — сдвиг 99 бит.
func TestNextBackoff_OverflowCappedToMax(t *testing.T) {
	t.Parallel()

	p := NewPolicy(200, 100*time.Millisecond, 2*time.Second, 0)
	require.Equal(t, 2*time.Second, p.NextBackoff(100))
	require.Equal(t, 2*time.Second, p.NextBackoff(1000))

	// База больше потолка: всегда MaxBackoff.
	pSmallMax := NewPolicy(5, 3*time.Second, 2*time.Second, 0) // невалидна — но формула не паникует
	require.Equal(t, 2*time.Second, pSmallMax.NextBackoff(1))
}

// TestNextBackoff_DeterministicJitterBounds — детерминированный джиттер:
// для фиксированного сида последовательность воспроизводима 1:1, и каждый
// отдельный вызов лежит в допуске [base*(1-j); base*(1+j)) от базы
// (база — та же формула без джиттера).
func TestNextBackoff_DeterministicJitterBounds(t *testing.T) {
	t.Parallel()

	const (
		initial = 100 * time.Millisecond
		max     = 2 * time.Second
		jitter  = 0.3
	)

	seq1 := sampleSequence(t, 42, 30)
	seq2 := sampleSequence(t, 42, 30)
	require.Equal(t, seq1, seq2, "фиксированный сид должен давать воспроизводимую последовательность")

	plain := NewPolicy(1, initial, max, 0)
	for attempt, d := range seq1 {
		base := plain.NextBackoff(attempt + 1)
		lo := time.Duration(float64(base) * (1 - jitter))
		hi := time.Duration(float64(base) * (1 + jitter))
		require.GreaterOrEqual(t, d, lo, "attempt %d: пауза ниже нижней границы джиттера", attempt+1)
		require.Less(t, d, hi, "attempt %d: пауза выше верхней границы джиттера", attempt+1)
	}
}

// sampleSequence — NextBackoff для attempts последовательных попыток
// с детерминированным сидом.
func sampleSequence(t *testing.T, seed int64, attempts int) []time.Duration {
	t.Helper()
	p := NewPolicyWithRand(attempts, 100*time.Millisecond, 2*time.Second, 0.3, rand.New(rand.NewSource(seed))) //nolint:gosec // детерминированный seed для теста формулы, крипто-стойкость не нужна
	out := make([]time.Duration, attempts)
	for i := range out {
		out[i] = p.NextBackoff(i + 1)
	}
	return out
}

// TestNextBackoff_JitterBoundsWithCap — перенос П5 (TestNext_JitterBounds):
// для каждой попытки 1..10 база экспоненциально растёт с потолком, джиттер
// держит результат в [0.7x; min(1.3x, Max)] от базы.
func TestNextBackoff_JitterBoundsWithCap(t *testing.T) {
	t.Parallel()

	const (
		initial = time.Second
		max     = 10 * time.Second
	)

	plain := NewPolicy(1, initial, max, 0)
	p := NewPolicyWithRand(11, initial, max, 0.3, rand.New(rand.NewSource(1))) //nolint:gosec // детерминированный seed для теста формулы, крипто-стойкость не нужна
	for attempt := 1; attempt <= 10; attempt++ {
		growth := plain.NextBackoff(attempt)
		lo := time.Duration(float64(growth) * 0.7)
		hi := time.Duration(float64(growth) * 1.3)
		if hi > max {
			hi = max
		}
		got := p.NextBackoff(attempt)
		require.GreaterOrEqual(t, got, lo, "attempt=%d: %v вне нижней границы", attempt, got)
		require.LessOrEqual(t, got, hi, "attempt=%d: %v вне верхней границы", attempt, got)
	}
}

// TestNextBackoff_JitterRespectsMax — перенос П5
// (TestNext_JitterRespectsMax): джиттер не пробивает потолок Max сверху.
// База и потолок равны — любой фактор джиттера капается до Max.
func TestNextBackoff_JitterRespectsMax(t *testing.T) {
	t.Parallel()

	p := NewPolicy(5, time.Second, time.Second, 0.5) // пакетный rand: thread-safe
	for i := 0; i < 100; i++ {
		got := p.NextBackoff(1)
		require.LessOrEqual(t, got, time.Second, "итерация %d: %v превышает Max=%v", i, got, time.Second)
	}
}

// TestNextBackoff_ZeroJitterMatchesFormula — Jitter=0: точное совпадение
// с базой (фактор 1 ровно), независимо от источника случайности. Перенос
// П5 (TestNext_NilRandNoPanic, TestNext_ZeroJitterIgnored): и nil-источник,
// и инъекция с Jitter=0 не должны менять точные значения и паниковать.
func TestNextBackoff_ZeroJitterMatchesFormula(t *testing.T) {
	t.Parallel()

	p := NewPolicy(5, 100*time.Millisecond, 2*time.Second, 0) // пакетный rand
	for attempt := 1; attempt <= 5; attempt++ {
		require.Equal(t, 100*time.Millisecond<<(attempt-1), p.NextBackoff(attempt))
	}

	pInjected := NewPolicyWithRand(5, 100*time.Millisecond, 2*time.Second, 0, rand.New(rand.NewSource(1))) //nolint:gosec // детерминированный seed для теста формулы, крипто-стойкость не нужна
	for attempt := 1; attempt <= 5; attempt++ {
		require.Equal(t, 100*time.Millisecond<<(attempt-1), pInjected.NextBackoff(attempt))
	}
}

// TestWaitPause_SleepsAndReturnsNil — перенос П5 (TestWait_SleepsAndReturnsNil):
// пауза спит по формуле и возвращает nil при живом контексте.
func TestWaitPause_SleepsAndReturnsNil(t *testing.T) {
	t.Parallel()

	p := NewPolicy(3, 20*time.Millisecond, 20*time.Millisecond, 0)
	start := time.Now()
	require.NoError(t, waitPause(context.Background(), p.NextBackoff(1)))
	require.GreaterOrEqual(t, time.Since(start), 20*time.Millisecond, "пауза короче формулы")
}

// TestWaitPause_CancelledContext — перенос П5 (TestWait_CancelledContext):
// отменённый контекст — немедленный ctx.Err() без сна.
func TestWaitPause_CancelledContext(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	err := waitPause(ctx, time.Hour)
	require.True(t, errors.Is(err, context.Canceled), "ожидается context.Canceled, получено: %v", err)
	require.Less(t, time.Since(start), time.Second, "пауза зависла на отменённом контексте")
}

// TestWaitPause_ContextCancelledMidSleep — перенос П5
// (TestWait_ContextCancelledMidSleep): контекст отменяется посреди сна —
// возврат ctx.Err() без досиживания.
func TestWaitPause_ContextCancelledMidSleep(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := waitPause(ctx, 5*time.Second)
	require.True(t, errors.Is(err, context.DeadlineExceeded), "ожидается context.DeadlineExceeded, получено: %v", err)
	require.Less(t, time.Since(start), time.Second, "пауза дожидалась полного сна")
}

// TestPolicy_Validate — зеркальные инварианты config.Validate (перенос
// П5 TestNewPolicy_FailClosed: fail-closed на невалидной конфигурации).
func TestPolicy_Validate(t *testing.T) {
	t.Parallel()

	require.NoError(t, NewPolicy(3, 10*time.Millisecond, 50*time.Millisecond, 0.3).Validate())

	err := NewPolicy(0, 10*time.Millisecond, 50*time.Millisecond, 0.3).Validate()
	require.Error(t, err)
	require.Contains(t, err.Error(), "attempts")

	err = NewPolicy(3, 50*time.Millisecond, 10*time.Millisecond, 0.3).Validate()
	require.Error(t, err)
	require.Contains(t, err.Error(), "initial_backoff")

	err = NewPolicy(3, 10*time.Millisecond, 50*time.Millisecond, 1).Validate()
	require.Error(t, err)
	require.Contains(t, err.Error(), "jitter")

	err = NewPolicy(3, 10*time.Millisecond, 50*time.Millisecond, -0.1).Validate()
	require.Error(t, err)
	require.Contains(t, err.Error(), "jitter")

	// Несколько проблем сразу: текст содержит все.
	err = NewPolicy(0, 50*time.Millisecond, 10*time.Millisecond, 2).Validate()
	require.Error(t, err)
	require.Contains(t, err.Error(), "attempts")
	require.Contains(t, err.Error(), "initial_backoff")
	require.Contains(t, err.Error(), "jitter")
}

// TestRun_FirstTrySuccess — перенос П5 (TestDo_FirstTrySuccess): успех
// с первой попытки — op вызван ровно один раз.
func TestRun_FirstTrySuccess(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64
	op := func() error {
		calls.Add(1)
		return nil
	}

	p := NewPolicy(3, time.Millisecond, 4*time.Millisecond, 0)
	require.NoError(t, p.Run(context.Background(), op, func(error) bool { return true }))
	require.EqualValues(t, 1, calls.Load(), "op вызван %d раз, ожидается 1", calls.Load())
}

// TestRun_RetriesThenSucceeds — перенос П5 (TestDo_RetriesThenSucceeds):
// ретраибельные ошибки — повтор до успеха.
func TestRun_RetriesThenSucceeds(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64
	op := func() error {
		if calls.Add(1) < 3 {
			return errTransient
		}
		return nil
	}

	p := NewPolicy(3, time.Millisecond, 4*time.Millisecond, 0)
	require.NoError(t, p.Run(context.Background(), op, isRetriableErr))
	require.EqualValues(t, 3, calls.Load(), "op вызван %d раз, ожидается 3", calls.Load())
}

// TestRun_NonRetriableStops — перенос П5 (TestDo_NonRetriableImmediate):
// неретраибельная ошибка — немедленный возврат без повторов.
func TestRun_NonRetriableStops(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64
	op := func() error {
		calls.Add(1)
		return errFatal
	}

	p := NewPolicy(5, time.Millisecond, 4*time.Millisecond, 0)
	start := time.Now()
	err := p.Run(context.Background(), op, isRetriableErr)

	require.ErrorIs(t, err, errFatal, "исходная ошибка без wrapper")
	require.EqualValues(t, 1, calls.Load(), "неретраибильная ошибка не ретраится")
	require.Less(t, time.Since(start), time.Millisecond, "без пауз: нет ожидания после отказа в ретрае")
}

// TestRun_Exhaustion — перенос П5 (TestDo_Exhaustion): исчерпание попыток
// — последняя ошибка наружу (wrapped, но errors.Is видит исходную).
func TestRun_Exhaustion(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64
	op := func() error {
		calls.Add(1)
		return errTransient
	}

	p := NewPolicy(3, time.Millisecond, 4*time.Millisecond, 0)
	err := p.Run(context.Background(), op, isRetriableErr)

	require.ErrorIs(t, err, errTransient, "последняя ошибка наружу (wrapped)")
	require.Contains(t, err.Error(), "исчерпаны попытки (3)")
	require.EqualValues(t, 3, calls.Load(), "оп вызван ровно Attempts раз")
}

// TestRun_AttemptsAndPauses — паузы между попытками сверяются с формулой:
// реальное время (правило 5), короткие интервалы, нижняя граница жёсткая,
// верхняя — допуск на -race.
func TestRun_AttemptsAndPauses(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64
	op := func() error {
		calls.Add(1)
		return errTransient
	}

	p := NewPolicy(3, 10*time.Millisecond, 50*time.Millisecond, 0)
	start := time.Now()
	err := p.Run(context.Background(), op, func(error) bool { return true })
	elapsed := time.Since(start)

	require.Error(t, err)
	require.True(t, errors.Is(err, errTransient), "исчерпание оборачивает последнюю ошибку")
	require.True(t, strings.Contains(err.Error(), "исчерпаны попытки (3)"))
	require.EqualValues(t, 3, calls.Load(), "ровно Attempts вызовов op")

	// Паузы: после попытки 1 — 10ms, после попытки 2 — 20ms. Нижняя
	// граница жёсткая (пауза не может быть короче формулы), верхняя —
	// 5x на медленный -race прогон.
	require.GreaterOrEqual(t, elapsed, 30*time.Millisecond, "паузы 10ms+20ms должны пройти")
	require.Less(t, elapsed, 150*time.Millisecond, "паузы в допуске формулы (запас на -race)")
}

// TestRun_WrappedErrorClassified — перенос П5 (TestDo_WrappedErrorClassified):
// обёрнутая через %w ошибка распознаётся классификатором.
func TestRun_WrappedErrorClassified(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64
	op := func() error {
		if calls.Add(1) == 1 {
			return fmt.Errorf("publish: %w", errTransient)
		}
		return nil
	}

	p := NewPolicy(2, time.Millisecond, 4*time.Millisecond, 0)
	require.NoError(t, p.Run(context.Background(), op, isRetriableErr))
	require.EqualValues(t, 2, calls.Load(), "wrapped-ошибка не распознана: op вызван %d раз", calls.Load())
}

// TestRun_ContextDeadlineDuringSleep — перенос П5
// (TestDo_ContextDeadlineDuringSleep): дедлайн контекста истекает во время
// сна — context.DeadlineExceeded вместо последней ошибки op, за
// ограниченное время (не hang).
func TestRun_ContextDeadlineDuringSleep(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()

	var calls atomic.Int64
	op := func() error {
		calls.Add(1)
		return errTransient
	}

	p := NewPolicy(3, 100*time.Millisecond, 400*time.Millisecond, 0) // сон дольше дедлайна
	start := time.Now()
	err := p.Run(ctx, op, isRetriableErr)

	require.True(t, errors.Is(err, context.DeadlineExceeded), "ожидается context.DeadlineExceeded, получено: %v", err)
	require.Less(t, time.Since(start), time.Second, "Run завис: %v", time.Since(start))
	require.EqualValues(t, 1, calls.Load(), "op вызван %d раз, ожидается 1 (второй сон не начался)", calls.Load())
}

// TestRun_CtxAlreadyCanceled — перенос П5 (TestDo_ContextCancelledBeforeStart):
// контекст отменён ДО вызова — op не выполняется вовсе.
func TestRun_CtxAlreadyCanceled(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var calls atomic.Int64
	op := func() error {
		calls.Add(1)
		return nil
	}

	p := NewPolicy(3, time.Millisecond, 4*time.Millisecond, 0)
	err := p.Run(ctx, op, isRetriableErr)

	require.Error(t, err)
	require.True(t, errors.Is(err, context.Canceled), "ошибка отмены должна быть различима")
	require.Zero(t, calls.Load(), "op не должен был выполниться, вызван %d раз", calls.Load())
}

// TestRun_ContextErrorFromOpNotRetried — перенос П5
// (TestDo_ContextErrorFromOpNotRetried): контекстная ошибка из самой op
// не ретраится даже при классификаторе «ретраится всё» — контекст мёртв.
func TestRun_ContextErrorFromOpNotRetried(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64
	op := func() error {
		calls.Add(1)
		return context.Canceled
	}

	p := NewPolicy(5, time.Millisecond, 4*time.Millisecond, 0)
	err := p.Run(context.Background(), op, func(error) bool { return true })

	require.True(t, errors.Is(err, context.Canceled), "ожидается context.Canceled, получено: %v", err)
	require.EqualValues(t, 1, calls.Load(), "op вызван %d раз, ожидается 1 (ошибка контекста не ретраится)", calls.Load())
}

// TestRun_RetriableNilMeansAll — перенос П5 (TestDo_NilClassifierRetriesEverything):
// nil-классификатор — ретраится всё, кроме ошибок контекста.
func TestRun_RetriableNilMeansAll(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64
	op := func() error {
		if calls.Add(1) < 3 {
			return errFatal
		}
		return nil
	}

	p := NewPolicy(3, time.Millisecond, 4*time.Millisecond, 0)
	require.NoError(t, p.Run(context.Background(), op, nil))
	require.EqualValues(t, 3, calls.Load(), "op вызван %d раз, ожидается 3", calls.Load())
}

// TestRun_InvalidPolicyFailsFast — невалидная политика не запускает op.
func TestRun_InvalidPolicyFailsFast(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64
	op := func() error {
		calls.Add(1)
		return nil
	}

	p := NewPolicy(0, 10*time.Millisecond, 50*time.Millisecond, 0)
	err := p.Run(context.Background(), op, func(error) bool { return true })

	require.Error(t, err)
	require.Contains(t, err.Error(), "невалидна")
	require.Zero(t, calls.Load())
}

// errTransient / errFatal — классификационные маркеры (перенос П5).
var errTransient = errors.New("транзиентная ошибка")
var errFatal = errors.New("фатальная ошибка")

func isRetriableErr(err error) bool {
	return errors.Is(err, errTransient)
}

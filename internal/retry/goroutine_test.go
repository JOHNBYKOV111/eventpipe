// goroutine_test.go — П18: жизненный цикл горутин ретраев.
//
// До Go 1.28 (testing/synctest недоступен — П36) проверки на реальном
// времени с короткими интервалами тестового конфига (10–200 мс) и
// polling по дедлайну (правило 6):
//   - «горутина сделала N ретраев и завершилась» — дедлайн на канале
//     завершения, точное число вызовов op;
//   - «горутина не утекла после отмены ctx» — отмена во время паузы
//     прерывает Run немедленно: elapsed меньше первой полной паузы;
//     несколько параллельных Run завершаются все, без сирот.
//
// Завершение горутины фиксируется каналом — это и есть проверка утечки:
// горутина, которая не вернулась бы из Run, не отправила бы в канал и
// уронила бы тест по дедлайну. Часы synctest заменят эти дедлайны в П36.
package retry

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// goroutineResult — итог Run из горутины: ошибка и число вызовов op.
type goroutineResult struct {
	err   error
	calls int64
}

// runInGoroutine — запускает Run в отдельной горутине: op обёрнут счётчиком
// (atomic, правило 9). Канал буферизован: горутина не зависнет на отправке,
// если тест уже упал.
func runInGoroutine(ctx context.Context, p Policy, op func() error, retriable func(error) bool, calls *atomic.Int64) <-chan goroutineResult {
	done := make(chan goroutineResult, 1)
	go func() {
		err := p.Run(ctx, func() error {
			calls.Add(1)
			return op()
		}, retriable)
		done <- goroutineResult{err: err, calls: calls.Load()}
	}()
	return done
}

// waitResult — polling завершения горутины с дедлайном: молчание — провал,
// а не вечное ожидание.
func waitResult(t *testing.T, ch <-chan goroutineResult, deadline time.Duration, what string) goroutineResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(deadline):
		t.Fatalf("горутина не завершилась за %v: %s", deadline, what)
		return goroutineResult{}
	}
}

// TestGoroutine_RunsToExhaustionAndCompletes — «горутина сделала N ретраев
// и завершилась»: op проваливается всегда, горутина делает ровно
// Attempts вызовов op и возвращает wrapped ошибку исчерпания. Завершение
// — polling по дедлайну, число попыток — точно по конфигу.
func TestGoroutine_RunsToExhaustionAndCompletes(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64
	op := func() error { return errTransient }

	p := NewPolicy(4, 10*time.Millisecond, 50*time.Millisecond, 0)
	start := time.Now()
	r := waitResult(t, runInGoroutine(context.Background(), p, op, func(error) bool { return true }, &calls), 5*time.Second, "исчерпание ретраев")
	elapsed := time.Since(start)

	require.Error(t, r.err)
	require.True(t, errors.Is(r.err, errTransient))
	require.EqualValues(t, 4, r.calls, "ровно Attempts вызовов op")
	// Паузы: 10+20+40 = 70ms минимум по формуле; верх — допуск на -race.
	require.GreaterOrEqual(t, elapsed, 70*time.Millisecond)
	require.Less(t, elapsed, 350*time.Millisecond)
}

// TestGoroutine_CtxCancelTerminatesDuringPause — «не утекла после отмены
// ctx»: отмена приходит во время паузы (первая пауза 100ms, cancel на
// 20ms). Горутина обязана завершиться раньше полной паузы — elapsed
// строго меньше 100ms доказывает, что отмена прервала ожидание, а не
// Run дождался таймера. Ошибка — context.Canceled (различимая).
func TestGoroutine_CtxCancelTerminatesDuringPause(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64
	op := func() error { return errTransient }

	p := NewPolicy(100, 100*time.Millisecond, 200*time.Millisecond, 0) // не исчерпать за тест
	ctx, cancel := context.WithCancel(context.Background())
	_ = time.AfterFunc(20*time.Millisecond, cancel)

	start := time.Now()
	r := waitResult(t, runInGoroutine(ctx, p, op, func(error) bool { return true }, &calls), 5*time.Second, "завершение после отмены ctx")
	elapsed := time.Since(start)

	require.Error(t, r.err)
	require.True(t, errors.Is(r.err, context.Canceled), "Run обязан вернуть ошибку отмены: %v", r.err)
	require.Less(t, elapsed, 100*time.Millisecond,
		"отмена должна прервать паузу немедленно (полная пауза — 100ms), got %v", elapsed)
	require.EqualValues(t, 1, r.calls, "op вызван один раз: отмена пришла в паузу после первой попытки")
}

// TestGoroutine_MultipleRunsTerminateOnCancel — несколько параллельных
// горутин ретраев: после отмены ctx завершаются все — без сирот, каждая
// с различимой ошибкой отмены. Это модель продакшн-оболочки: ретраи
// конкурентных публикаций гасятся одной отменой.
func TestGoroutine_MultipleRunsTerminateOnCancel(t *testing.T) {
	t.Parallel()

	const workers = 5
	var calls atomic.Int64
	op := func() error { return errTransient }

	p := NewPolicy(1000, 50*time.Millisecond, 100*time.Millisecond, 0)
	ctx, cancel := context.WithCancel(context.Background())
	_ = time.AfterFunc(10*time.Millisecond, cancel)

	start := time.Now()
	results := make([]<-chan goroutineResult, workers)
	for i := range results {
		results[i] = runInGoroutine(ctx, p, op, func(error) bool { return true }, &calls)
	}
	for i, ch := range results {
		r := waitResult(t, ch, 5*time.Second, fmt.Sprintf("воркер %d не завершился после отмены", i))
		require.True(t, errors.Is(r.err, context.Canceled), "воркер %d: ожидалась ошибка отмены, got %v", i, r.err)
	}
	require.Less(t, time.Since(start), 500*time.Millisecond,
		"все воркеры должны завершиться на первой прерванной паузе, не дожидаясь исчерпания Attempts")
}

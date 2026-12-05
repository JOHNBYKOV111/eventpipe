// dedup_test.go — П16: три ветки SET NX EX на реальном Redis (правило 4:
// real-only, без моков и фейков):
//  1. первый вызов → acquired;
//  2. повтор по тому же ключу → duplicate;
//  3. TTL 100 мс из тестового конфига → истёк → снова acquired.
//
// Истечение проверяется поллингом с дедлайном (правило 6), не sleep'ом
// на грани.
package dedup_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/johnbykov1989/eventpipe/internal/dedup"
	"github.com/johnbykov1989/eventpipe/testkit"
)

const (
	// testTTL — TTL из тестового конфига: 100 мс, чтобы истечение
	// проверялось быстро, но успевало зафиксировать duplicate-ветку.
	testTTL = 100 * time.Millisecond
	// expiryDeadline — дедлайн ожидания истечения TTL: поллинг каждые 10 мс.
	expiryDeadline = 10 * time.Second
	// pollStep — шаг поллинга при ожидании истечения.
	pollStep = 10 * time.Millisecond
)

// TestAcquire_FirstCallAcquired — ветка 1: первый вызов по ключу →
// acquired.
func TestAcquire_FirstCallAcquired(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	rdb := testkit.NewRedis(ctx, t)
	key := t.Name() + "-1"

	d := dedup.NewClient(rdb, testTTL)
	acquired, err := d.Acquire(ctx, key)
	require.NoError(t, err)
	require.True(t, acquired, "первый вызов должен захватывать ключ")
}

// TestAcquire_RepeatIsDuplicate — ветка 2: повторный вызов по тому же
// ключу, пока ключ жив → duplicate (не acquired).
func TestAcquire_RepeatIsDuplicate(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	rdb := testkit.NewRedis(ctx, t)
	key := t.Name() + "-2"

	d := dedup.NewClient(rdb, testTTL)
	acquired, err := d.Acquire(ctx, key)
	require.NoError(t, err)
	require.True(t, acquired)

	acquired, err = d.Acquire(ctx, key)
	require.NoError(t, err)
	require.False(t, acquired, "повтор по живому ключу должен быть duplicate")
}

// TestAcquire_TTLExpiryRecaptures — ветка 3: TTL 100 мс истёк → ключ
// свободен → снова acquired. Поллинг с дедлайном, не фиксированный sleep.
//
// Нижняя граница замера — testTTL-5ms (см. комментарий в теле): серверный
// TTL стартует в момент обработки первого SET на стороне Redis, до
// клиентского ответа, поэтому elapsed может быть до RTT+обработки меньше
// TTL. Это измерение чужого таймера через сеть — в отличие от собственных
// таймеров П18, где нижняя граница жёсткая.
func TestAcquire_TTLExpiryRecaptures(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	rdb := testkit.NewRedis(ctx, t)
	key := t.Name() + "-3"

	d := dedup.NewClient(rdb, testTTL)
	acquired, err := d.Acquire(ctx, key)
	require.NoError(t, err)
	require.True(t, acquired)

	// Точка замера — сразу после постановки ключа (первый Acquire),
	// до duplicate-проверки: иначе elapsed пропускает часть срока
	// жизни ключа и нижняя граница занижается ещё сильнее.
	start := time.Now()

	acquired, err = d.Acquire(ctx, key)
	require.NoError(t, err)
	require.False(t, acquired, "до истечения TTL ключ должен держаться")

	// Поллинг до истечения TTL: ключ должен освободиться сам, без DEL.
	for {
		acquired, err = d.Acquire(ctx, key)
		require.NoError(t, err)
		if acquired {
			break
		}
		if time.Since(start) >= expiryDeadline {
			t.Fatalf("TTL %v не истёк за %v: ключ не освободился", testTTL, expiryDeadline)
		}
		time.Sleep(pollStep)
	}
	// Нижняя граница — testTTL-5ms, не testTTL: серверный TTL стартует
	// в момент обработки первого SET на стороне Redis, до клиентского
	// ответа, поэтому elapsed может быть до RTT+обработки меньше TTL.
	// Это измерение чужого таймера через сеть — в отличие от собственных
	// таймеров П18, где нижняя граница жёсткая. Допуск 5ms перекрывает
	// локальный RTT с запасом под -race. Верхняя граница — expiryDeadline.
	require.GreaterOrEqual(t, time.Since(start), testTTL-5*time.Millisecond, "ключ освободился заметно раньше TTL")
}

package health

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// fakeChecker — чекер с заранее заданным результатом.
type fakeChecker struct{ err error }

func (f fakeChecker) Ping(context.Context) error { return f.err }

// slowChecker — чекер, который «пингует» дольше delay: через контекст
// моделируется зависший брокер.
type slowChecker struct{ delay time.Duration }

func (s slowChecker) Ping(ctx context.Context) error {
	select {
	case <-time.After(s.delay):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// TestNewHandler_DefaultTimeout — нулевой (и отрицательный) таймаут
// заменяется дефолтом: ручка не должна зависнуть навсегда, если забыли
// указать дедлайн при wiring'е.
func TestNewHandler_DefaultTimeout(t *testing.T) {
	require.Equal(t, 3*time.Second, NewHandler(fakeChecker{}, 0).timeout)
	require.Equal(t, 3*time.Second, NewHandler(fakeChecker{}, -time.Second).timeout)
}

// TestNewHandler_ExplicitTimeout — явный таймаут сохраняется как есть.
func TestNewHandler_ExplicitTimeout(t *testing.T) {
	require.Equal(t, time.Second, NewHandler(fakeChecker{}, time.Second).timeout)
}

// TestServeHTTP_OK — ping прошёл: 200 и тело "ok".
func TestServeHTTP_OK(t *testing.T) {
	h := NewHandler(fakeChecker{}, time.Second)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "ok\n", rec.Body.String())
}

// TestServeHTTP_Degraded — ping вернул ошибку: 503, причина в теле в
// человекочитаемом виде — оператор на дашборде видит, что сломалось,
// не открывая логи.
func TestServeHTTP_Degraded(t *testing.T) {
	h := NewHandler(fakeChecker{errors.New("connection refused")}, time.Second)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
	require.Contains(t, rec.Body.String(), "degraded: connection refused")
}

// TestServeHTTP_Timeout — брокер «завис»: контекст ping истекает раньше,
// чем чекер вернулся. Ожидание — 503, а ручка не должна висеть дольше
// таймаута: kill-тест П8 опирается на это поведение.
func TestServeHTTP_Timeout(t *testing.T) {
	h := NewHandler(slowChecker{delay: 300 * time.Millisecond}, 20*time.Millisecond)

	rec := httptest.NewRecorder()
	start := time.Now()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	elapsed := time.Since(start)

	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
	require.Less(t, elapsed, 300*time.Millisecond,
		"ручка ждала дольше таймаута — дедлайн ping не сработал")
}

// TestServeHTTP_ContextCancelled — чекер, уважающий контекст, получает
// сигнал отмены: ctx.Err() возвращается в Ping, а не игнорируется.
func TestServeHTTP_ContextCancelled(t *testing.T) {
	h := NewHandler(slowChecker{delay: time.Minute}, 20*time.Millisecond)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
	require.Contains(t, rec.Body.String(), "context deadline exceeded")
}

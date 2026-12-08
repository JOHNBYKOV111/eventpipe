// П26: юнит матрицы (правило 2): агрегация статусов — реальный HTTP
// через httptest.Server, проверки — реальный ping: живой dial и
// dial на закрытый порт (реальный сетевой отказ, не мок).

package health

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type dialCheck struct{ addr string }

func (d dialCheck) Ping(ctx context.Context) error {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", d.addr)
	if err != nil {
		return err
	}
	return conn.Close()
}

// kafkaAddrFromEnv возвращает первый брокер из TEST_KAFKA_BROKERS,
// или localhost:9092 для CI (где Kafka на стандартном порту).
func kafkaAddrFromEnv() string {
	if env := os.Getenv("TEST_KAFKA_BROKERS"); env != "" {
		parts := strings.Split(env, ",")
		if len(parts) > 0 {
			return strings.TrimSpace(parts[0])
		}
	}
	return "localhost:9092"
}

func TestMatrixOK(t *testing.T) {
	// redis:6379 (CI) / 56379 (локально) — реальный живой сервис.
	redisAddr := os.Getenv("TEST_REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}
	m := NewMatrix(2*time.Second, NamedCheck{Name: "redis", Check: dialCheck{addr: redisAddr}})
	srv := httptest.NewServer(m)
	defer srv.Close()

	resp, err := http.Get(srv.URL)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var body map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	require.Equal(t, "ok", body["status"])
}

func TestMatrixDegraded(t *testing.T) {
	m := NewMatrix(2*time.Second,
		NamedCheck{Name: "kafka", Check: dialCheck{addr: kafkaAddrFromEnv()}},
		NamedCheck{Name: "redis", Check: dialCheck{addr: "127.0.0.1:1"}},
	)
	srv := httptest.NewServer(m)
	defer srv.Close()

	resp, err := http.Get(srv.URL)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)

	var body struct {
		Status string                     `json:"status"`
		Checks map[string]checkStatusJSON `json:"checks"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	require.Equal(t, "degraded", body.Status)
	require.Equal(t, "ok", body.Checks["kafka"].Status)
	require.Equal(t, "degraded", body.Checks["redis"].Status)
	require.NotEmpty(t, body.Checks["redis"].Detail)
}

type checkStatusJSON struct {
	Status string `json:"status"`
	Detail string `json:"detail"`
}

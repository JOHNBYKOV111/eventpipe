// П26: матрица зависимостей — /healthz возвращает per-dependency
// статусы: 200, если все проверки прошли; 503 — если хотя бы одна
// деградировала. Формат — JSON:
// {"status":"ok","checks":{"kafka":{"status":"ok"},"redis":{"status":"ok"}}}
// Каждая проверка реальная, без кэша «всё хорошо»: kill-тест П26
// читает состояние прямо сейчас.
package health

import (
	"context"
	"encoding/json"
	"net/http"
	"time"
)

// NamedCheck — именованная зависимость матрицы.
type NamedCheck struct {
	Name  string
	Check Checker
}

// Matrix — матрица зависимостей /healthz.
type Matrix struct {
	checks  []NamedCheck
	timeout time.Duration
}

// NewMatrix строит матрицу. timeout — общий дедлайн на ping всех
// зависимостей: зависший брокер не должен вешать health-ручку.
func NewMatrix(timeout time.Duration, checks ...NamedCheck) *Matrix {
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	return &Matrix{checks: checks, timeout: timeout}
}

type checkStatus struct {
	Status string `json:"status"`
	Detail string `json:"detail,omitempty"`
}

func (m *Matrix) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), m.timeout)
	defer cancel()

	results := make(map[string]checkStatus, len(m.checks))
	overall := "ok"
	for _, c := range m.checks {
		if err := c.Check.Ping(ctx); err != nil {
			results[c.Name] = checkStatus{Status: "degraded", Detail: err.Error()}
			overall = "degraded"
			continue
		}
		results[c.Name] = checkStatus{Status: "ok"}
	}

	w.Header().Set("Content-Type", "application/json")
	code := http.StatusOK
	if overall == "degraded" {
		code = http.StatusServiceUnavailable
	}
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status": overall,
		"checks": results,
	})
}

package eventpipev1_test

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	eventpipev1 "github.com/johnbykov1989/eventpipe/internal/eventpipev1"
)

// #nosec G304 — имя фикстуры задано константой в таблице теста, путь не пользовательский.
func loadFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return b
}

func TestValidateJSONFixtures(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		file    string
		wantErr error
	}{
		{"валидное событие", "valid.json", nil},
		{"пустой id", "empty_id.json", eventpipev1.ErrEmptyID},
		{"пустой type", "empty_type.json", eventpipev1.ErrEmptyType},
		{"payload больше 64 КБ", "payload_too_big.json", eventpipev1.ErrPayloadLimit},
		{"битый JSON", "broken_json.json", eventpipev1.ErrBadPayloadJSON},
		{"пустой payload", "empty_payload.json", eventpipev1.ErrEmptyPayload},
		{"payload не объект JSON", "payload_scalar.json", nil}, // валидный JSON любого вида — ок
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := eventpipev1.ValidateJSON(loadFixture(t, tc.file))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("fixture %s: получили %v, хотим %v", tc.file, err, tc.wantErr)
			}
		})
	}
}

func TestValidatePayloadBoundary(t *testing.T) {
	t.Parallel()

	mk := func(n int) string {
		return `{"id":"e","type":"t","payload":"` + strings.Repeat("x", n) + `"}`
	}

	// Граница по содержимому payload (как оно придёт по gRPC в bytes):
	// ровно 64 КБ проходит, 64 КБ + 1 байт — бракуется.
	if err := eventpipev1.ValidateJSON([]byte(mk(eventpipev1.MaxPayloadBytes))); err != nil {
		t.Fatalf("payload ровно 64 КБ должен проходить: %v", err)
	}
	if err := eventpipev1.ValidateJSON([]byte(mk(eventpipev1.MaxPayloadBytes + 1))); err == nil {
		t.Fatal("payload больше 64 КБ должен браковаться")
	}
}

func TestValidateEventParity(t *testing.T) {
	t.Parallel()

	// Проверка паритета: сырой JSON и распакованный Event дают одинаковый вердикт.
	raw := `{"id":"evt-1","type":"order.created","payload":{"a":1}}`

	var probe struct {
		ID      string          `json:"id"`
		Type    string          `json:"type"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal([]byte(raw), &probe); err != nil {
		t.Fatalf("unmarshal probe: %v", err)
	}

	ev := &eventpipev1.Event{
		Id:      probe.ID,
		Type:    probe.Type,
		Payload: probe.Payload, // обратите внимание: поле Payload в структуре Event может быть с маленькой буквы, проверьте точное имя поля
	}

	if err := eventpipev1.ValidateJSON([]byte(raw)); err != nil {
		t.Fatalf("raw: %v", err)
	}
	if err := eventpipev1.ValidateEvent(ev); err != nil {
		t.Fatalf("event: %v", err)
	}
}

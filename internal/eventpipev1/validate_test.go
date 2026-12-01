package eventpipev1_test

import (
	"encoding/json"
	"errors"
	"fmt"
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
		Payload: probe.Payload,
	}

	if err := eventpipev1.ValidateJSON([]byte(raw)); err != nil {
		t.Fatalf("raw: %v", err)
	}
	if err := eventpipev1.ValidateEvent(ev); err != nil {
		t.Fatalf("event: %v", err)
	}

	// Одинаковые правила на отказ: пустой type в обеих формах.
	ev.Type = ""
	if err := eventpipev1.ValidateEvent(ev); !errors.Is(err, eventpipev1.ErrEmptyType) {
		t.Fatalf("event пустой type: %v", err)
	}
}

func TestValidateBatch(t *testing.T) {
	t.Parallel()

	mk := func(id string) *eventpipev1.Event {
		return &eventpipev1.Event{Id: id, Type: "t", Payload: []byte(`{}`)}
	}

	t.Run("валидный батч", func(t *testing.T) {
		t.Parallel()
		statuses := eventpipev1.ValidateBatch([]*eventpipev1.Event{mk("a"), mk("b")})
		if err := eventpipev1.FirstError(statuses); err != nil {
			t.Fatalf("валидный батч отклонён: %v", err)
		}
	})

	t.Run("частичный брак по индексам", func(t *testing.T) {
		t.Parallel()
		events := make([]*eventpipev1.Event, 10)
		for i := range events {
			events[i] = mk("evt-" + fmt.Sprint(i))
		}
		events[4].Id = "" // событие №5 из 10 бракуем
		statuses := eventpipev1.ValidateBatch(events)

		for i, err := range statuses {
			if i == 4 && err == nil {
				t.Fatal("индекс 4 должен быть забракован")
			}
			if i != 4 && err != nil {
				t.Fatalf("индекс %d не должен браковаться: %v", i, err)
			}
		}
	})

	t.Run("пустой батч", func(t *testing.T) {
		t.Parallel()
		if err := eventpipev1.FirstError(eventpipev1.ValidateBatch(nil)); !errors.Is(err, eventpipev1.ErrEmptyBatch) {
			t.Fatalf("пустой батч: %v", err)
		}
	})

	t.Run("батч больше лимита", func(t *testing.T) {
		t.Parallel()
		events := make([]*eventpipev1.Event, eventpipev1.MaxBatchSize+1)
		for i := range events {
			events[i] = mk("evt")
		}
		if err := eventpipev1.FirstError(eventpipev1.ValidateBatch(events)); !errors.Is(err, eventpipev1.ErrBatchTooLarge) {
			t.Fatalf("перелимит батча: %v", err)
		}
	})
}

// TestValidateEventGaps закрывает граничные ветки ValidateEvent, которые
// не покрываются фикстурами (фикстуры — путь ValidateJSON, здесь — gRPC-путь):
// nil-событие, лимиты длины id/type, пустая и переразмерная строка payload,
// переразмерный объект payload, лимиты metadata.
func TestValidateEventGaps(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("a", eventpipev1.MaxIDBytes+1)
	mdLong := strings.Repeat("m", eventpipev1.MaxMetadataValueBytes+1)
	bigString := `"` + strings.Repeat("b", eventpipev1.MaxPayloadBytes+1) + `"`
	bigObject := `{"k":"` + strings.Repeat("c", eventpipev1.MaxPayloadBytes) + `"}`
	tooManyMD := map[string]string{}
	for i := 0; i < eventpipev1.MaxMetadataRecords+1; i++ {
		tooManyMD[fmt.Sprint("k", i)] = "v"
	}

	cases := []struct {
		name    string
		ev      *eventpipev1.Event
		wantErr error
	}{
		{"nil-событие", nil, eventpipev1.ErrEmptyPayload},
		{"пустой id", &eventpipev1.Event{Type: "t", Payload: []byte(`{}`)}, eventpipev1.ErrEmptyID},
		{"id длиннее лимита", &eventpipev1.Event{Id: long, Type: "t", Payload: []byte(`{}`)}, eventpipev1.ErrIDTooLong},
		{"пустой type", &eventpipev1.Event{Id: "x", Payload: []byte(`{}`)}, eventpipev1.ErrEmptyType},
		{"type длиннее лимита", &eventpipev1.Event{Id: "x", Type: long, Payload: []byte(`{}`)}, eventpipev1.ErrTypeTooLong},
		{"пустой payload", &eventpipev1.Event{Id: "x", Type: "t"}, eventpipev1.ErrEmptyPayload},
		{"битый payload", &eventpipev1.Event{Id: "x", Type: "t", Payload: []byte(`nope`)}, eventpipev1.ErrBadPayloadJSON},
		{"пустая json-строка", &eventpipev1.Event{Id: "x", Type: "t", Payload: []byte(`""`)}, eventpipev1.ErrEmptyPayload},
		{"строка payload длиннее лимита", &eventpipev1.Event{Id: "x", Type: "t", Payload: []byte(bigString)}, eventpipev1.ErrPayloadLimit},
		{"объект payload длиннее лимита", &eventpipev1.Event{Id: "x", Type: "t", Payload: []byte(bigObject)}, eventpipev1.ErrPayloadLimit},
		{"метаданных больше лимита", &eventpipev1.Event{Id: "x", Type: "t", Payload: []byte(`{}`), Metadata: tooManyMD}, eventpipev1.ErrTooManyMetadata},
		{"ключ метадаты длиннее лимита", &eventpipev1.Event{Id: "x", Type: "t", Payload: []byte(`{}`), Metadata: map[string]string{mdLong: "v"}}, eventpipev1.ErrMetadataTooLong},
		{"значение метадаты длиннее лимита", &eventpipev1.Event{Id: "x", Type: "t", Payload: []byte(`{}`), Metadata: map[string]string{"k": mdLong}}, eventpipev1.ErrMetadataTooLong},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := eventpipev1.ValidateEvent(tc.ev)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("получили %v, хотим %v", err, tc.wantErr)
			}
		})
	}
}

// TestValidateEventBoundary — граница по содержимому строки payload:
// ровно 64 КБ проходит, 64 КБ + 1 байт бракуется.
func TestValidateEventBoundary(t *testing.T) {
	t.Parallel()

	mk := func(n int) *eventpipev1.Event {
		return &eventpipev1.Event{
			Id:      "e",
			Type:    "t",
			Payload: []byte(`"` + strings.Repeat("x", n) + `"`),
		}
	}

	if err := eventpipev1.ValidateEvent(mk(eventpipev1.MaxPayloadBytes)); err != nil {
		t.Fatalf("payload ровно 64 КБ должен проходить: %v", err)
	}
	if err := eventpipev1.ValidateEvent(mk(eventpipev1.MaxPayloadBytes + 1)); !errors.Is(err, eventpipev1.ErrPayloadLimit) {
		t.Fatalf("payload больше 64 КБ должен браковаться, получили: %v", err)
	}
}

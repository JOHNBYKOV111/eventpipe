// Package eventpipev1 содержит контракт v1 (сгенерированный код) и правила
// валидации событий. Валидация едина для входа gRPC (Publish/PublishBatch)
// и для сырых событий: одни лимиты, одни ошибки — расхождений не бывает.
package eventpipev1

import (
	"encoding/json"
	"errors"
	"fmt"
)

const (
	// MaxIDBytes — лимит длины id события.
	MaxIDBytes = 128
	// MaxTypeBytes — лимит длины type события.
	MaxTypeBytes = 128
	// MaxPayloadBytes — лимит размера payload (64 КБ).
	MaxPayloadBytes = 64 * 1024
	// MaxMetadataRecords — максимум записей в metadata.
	MaxMetadataRecords = 32
	// MaxMetadataValueBytes — лимит длины ключа и значения в metadata.
	MaxMetadataValueBytes = 256
	// MaxBatchSize — максимум событий в одном PublishBatch.
	MaxBatchSize = 100
)

var (
	ErrEmptyID         = errors.New("eventpipe: пустой id")
	ErrIDTooLong       = fmt.Errorf("eventpipe: id длиннее %d байт", MaxIDBytes)
	ErrEmptyType       = errors.New("eventpipe: пустой type")
	ErrTypeTooLong     = fmt.Errorf("eventpipe: type длиннее %d байт", MaxTypeBytes)
	ErrEmptyPayload    = errors.New("eventpipe: пустой payload")
	ErrPayloadLimit    = fmt.Errorf("eventpipe: payload больше %d байт", MaxPayloadBytes)
	ErrBadPayloadJSON  = errors.New("eventpipe: payload не является валидным JSON")
	ErrTooManyMetadata = fmt.Errorf("eventpipe: metadata больше %d записей", MaxMetadataRecords)
	ErrMetadataTooLong = fmt.Errorf("eventpipe: ключ/значение metadata длиннее %d байт", MaxMetadataValueBytes)
	ErrEmptyBatch      = errors.New("eventpipe: пустой батч")
	ErrBatchTooLarge   = fmt.Errorf("eventpipe: батч больше %d событий", MaxBatchSize)
)

// ValidateJSON проверяет сырое событие: обязательные поля, лимиты и
// валидность JSON в payload. Используется до распаковки в Event.
func ValidateJSON(raw []byte) error {
	var ev struct {
		ID       string            `json:"id"`
		Type     string            `json:"type"`
		Payload  json.RawMessage   `json:"payload"`
		Metadata map[string]string `json:"metadata"`
	}
	if err := json.Unmarshal(raw, &ev); err != nil {
		return fmt.Errorf("%w: %v", ErrBadPayloadJSON, err)
	}
	if err := validateID(ev.ID); err != nil {
		return err
	}
	if err := validateType(ev.Type); err != nil {
		return err
	}
	if err := validatePayload(ev.Payload); err != nil {
		return err
	}
	return validateMetadata(ev.Metadata)
}

// ValidateEvent — та же проверка для уже распакованного Event (путь gRPC).
// Правила идентичны ValidateJSON: контракты не расходятся.
func ValidateEvent(ev *Event) error {
	if ev == nil {
		return ErrEmptyPayload
	}
	if err := validateID(ev.GetId()); err != nil {
		return err
	}
	if err := validateType(ev.GetType()); err != nil {
		return err
	}
	if err := validatePayload(ev.GetPayload()); err != nil {
		return err
	}
	return validateMetadata(ev.GetMetadata())
}

func validateID(id string) error {
	switch {
	case id == "":
		return ErrEmptyID
	case len(id) > MaxIDBytes:
		return ErrIDTooLong
	default:
		return nil
	}
}

func validateType(typ string) error {
	switch {
	case typ == "":
		return ErrEmptyType
	case len(typ) > MaxTypeBytes:
		return ErrTypeTooLong
	default:
		return nil
	}
}

func validatePayload(payload []byte) error {
	switch {
	case len(payload) == 0:
		return ErrEmptyPayload
	case !json.Valid(payload):
		return ErrBadPayloadJSON
	}

	// payload — JSON-строка: меряем содержимое (без кавычек). Это те же
	// байты, что придут в Event.Payload по gRPC, — паритет путей сохранён.
	var s string
	if err := json.Unmarshal(payload, &s); err == nil {
		if len(s) == 0 {
			return ErrEmptyPayload
		}
		if len(s) > MaxPayloadBytes {
			return ErrPayloadLimit
		}
		return nil
	}

	// Остальной JSON (объект, массив, число) — меряем как записано.
	if len(payload) > MaxPayloadBytes {
		return ErrPayloadLimit
	}
	return nil
}

func validateMetadata(md map[string]string) error {
	if len(md) > MaxMetadataRecords {
		return ErrTooManyMetadata
	}
	for k, v := range md {
		if len(k) > MaxMetadataValueBytes || len(v) > MaxMetadataValueBytes {
			return ErrMetadataTooLong
		}
	}
	return nil
}

// ValidateBatch проверяет батч целиком и возвращает срез результатов
// по индексам: statuses[i] == nil — событие валидно.
func ValidateBatch(events []*Event) []error {
	if len(events) == 0 {
		return []error{ErrEmptyBatch}
	}
	if len(events) > MaxBatchSize {
		return []error{ErrBatchTooLarge}
	}
	statuses := make([]error, len(events))
	for i, ev := range events {
		statuses[i] = ValidateEvent(ev)
	}
	return statuses
}

// FirstError — хелпер: первая ошибка из среза статусов батча.
func FirstError(statuses []error) error {
	for _, err := range statuses {
		if err != nil {
			return err
		}
	}
	return nil
}

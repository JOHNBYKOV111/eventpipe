// service.go — П19: DLQ-слой конвейера consume.
//
// Полномочия файла (остальное — в consumer.go, П13/П14):
//   - маркеры ошибок декода, по которым воркер классифицирует
//     ядовитую запись (errors.Is в poisonToDLQ, consumer.go);
//   - классификация ошибки декода в машинный код причины DLQ —
//     заголовок dlq_reason; ручной разбор решает разные проблемы
//     разными способами (битая запись ≠ неизвестная версия схемы).
//
// Правило 2 (расщепление): решение «ретрай или DLQ» — чистая логика
// PoisonQueue (dlq.go); фактическая публикация с заголовками —
// produce.DLQWriter против реального Kafka. Обёртка-фильтр над
// Handler не нужна: декод выполняется в воркере до сборки батча,
// poison-записи до Handler не доходят (YAGNI).
package consume

import "errors"

// ErrEmptyKey — запись без ключа партиции (source): П14 fail-closed.
// Пустой source на проводе не существует (produce fail-closed на
// пустом source) — значит, это чужая запись или повреждение.
var ErrEmptyKey = errors.New("consume: запись без ключа (source)")

// ErrUnknownSchema — неизвестная версия схемы в metadata (П19,
// реальная ветка декодера): v1 — schema_version = 1 или отсутствует
// (совместимость с записями П14).
var ErrUnknownSchema = errors.New("consume: неизвестная версия схемы")

// ClassifyDecodeError — ошибка декода → машинный код причины DLQ
// (заголовок dlq_reason). Причины различимы сознательно: «битую
// запись» и «новую схему на проводе» ручной разбор решает
// по-разному (первая — починить/выкинуть, вторая — осознать
// миграцию wire-формата).
func ClassifyDecodeError(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrEmptyKey):
		return DLQReasonEmptyKey
	case errors.Is(err, ErrUnknownSchema):
		return DLQReasonUnknownSchema
	default:
		return DLQReasonDecode
	}
}

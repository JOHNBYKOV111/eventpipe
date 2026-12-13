// Пакет produce: батчевая публикация. Файл batch.go.
package produce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/johnbykov1989/eventpipe/internal/eventpipev1"
	"github.com/johnbykov1989/eventpipe/internal/obs/tracing"
)

// MaxBatchSize — алиас на контракт v1: единственный источник правды о лимите
// батча — eventpipev1. Расхождений между границей gRPC и продюсером не бывает.
const MaxBatchSize = eventpipev1.MaxBatchSize

// ErrBatchTooLarge — алиас сентинела контракта, различим через errors.Is.
var ErrBatchTooLarge = eventpipev1.ErrBatchTooLarge

// BatchStatus — результат обработки одного события батча, по индексу входа.
// Инвариант: len(статусов) == len(входных событий), порядок сохранён.
type BatchStatus struct {
	Index int   // индекс события во входном батче
	Err   error // nil — опубликовано; ошибка валидации — rejection; иначе — ошибка продюсера
}

// Published — событие принято продюсером.
func (s BatchStatus) Published() bool { return s.Err == nil }

// Group — события одного source. Служебная структура для PublishGroups:
// продюсер партиционирует по Key=source, поэтому группы собирает вызывающий.
type Group struct {
	Source string   // ключ партиционирования (непустой)
	Events [][]byte // события группы, каждый — валидный JSON
}

// PublishGroups валидирует каждое событие всех групп и публикует ТОЛЬКО
// валидные ОДНИМ синхронным ProduceSync на весь батч.
//
// Контракт:
//   - len(статусов) == суммарное число событий по всем группам, порядок
//     совпадает с порядком входа (группа за группой, событие за событием);
//   - ошибка валидации события не влияет на публикацию остальных (per-index);
//   - невалидные события не попадают в Kafka ни в каком виде;
//   - ошибки продюсера возвращаются в статус соответствующего индекса,
//     без hang: каждая попытка ограничена дедлайном produceRequestTimeout;
//   - суммарный размер больше MaxBatchSize — ErrBatchTooLarge, ничего
//     не публикуется.
//
// Публикация батчевая: все валидные записи ВСЕХ групп уходят ОДНИМ
// синхронным ProduceSync — acks=all ждётся один раз на батч, а не на группу
// (раньше publishGrouped делал по ProduceSync на группу: при ~32 группах
// на батч это было 32 последовательных сетевых раунд-трипа, что и давало
// средние ~20 мс на батч). Брокер объединяет записи в один produce-запрос
// на партицию — round-trips схлопываются до числа затронутых партиций.
// At-least-once (П4) сохраняется: ответ клиенту — только после ack всех
// записей. При ошибке попытки ретраится батч целиком: идемпотентный
// продюсер делает повторы безопасными (брокер дедуплицирует по
// producer id + sequence), дубли — ожидаемая плата за at-least-once.
//
// Потокобезопасность: общего изменяемого состояния здесь нет; вся синхронизация —
// внутри клиента kgo (П4: idempotent, acks=all, ретрай-политика).
func (p *Producer) PublishGroups(
	ctx context.Context,
	groups []Group,
) ([]BatchStatus, error) {
	if err := p.failClosed(); err != nil {
		return nil, err
	}

	// Контракты до какой-либо работы: пустые source недопустимы, суммарный
	// батч — в пределах лимита v1 (лимит на батч целиком, не на группу).
	total := 0
	for _, g := range groups {
		if strings.TrimSpace(g.Source) == "" {
			return nil, errors.New("produce: пустой source — нечего класть в ключ партиции")
		}
		total += len(g.Events)
	}
	if total > MaxBatchSize {
		return nil, fmt.Errorf("produce: батч из %d событий больше лимита %d: %w",
			total, MaxBatchSize, ErrBatchTooLarge)
	}
	if ctx.Err() != nil {
		return nil, fmt.Errorf("produce: контекст отменён до записи: %w", ctx.Err())
	}
	if total == 0 {
		return []BatchStatus{}, nil
	}

	statuses := make([]BatchStatus, total)

	// Развёртка групп в плоские слайсы: индексы статусов совпадают с индексами
	// входного батча целиком — сервису не нужно мапить группы обратно.
	events := make([][]byte, total)
	sources := make([]string, total)
	k := 0
	for _, g := range groups {
		for _, ev := range g.Events {
			events[k] = ev
			sources[k] = g.Source
			k++
		}
	}

	// Фаза 1: валидация per-index — чистая логика, без сети и блокировок.
	// Правила те же, что на входе gRPC (П1): одни лимиты, одни ошибки.
	valid := make([]int, 0, total)
	for i, ev := range events {
		if err := eventpipev1.ValidateJSON(ev); err != nil {
			statuses[i] = BatchStatus{Index: i, Err: err}
			continue
		}
		valid = append(valid, i)
	}
	if len(valid) == 0 {
		return statuses, nil
	}

	// Фаза 2: сборка записей валидных событий. Один спан на батч вместо
	// спана на группу: трейс-контекст инжектится во все записи, консюмер
	// свяжет их с батчем; трейсинг больше не множит накладные расходы.
	tracer := otel.Tracer("eventpipe/produce")
	bctx, span := tracer.Start(ctx, "produce.PublishBatch", trace.WithAttributes(
		attribute.Int("groups.count", len(groups)),
		attribute.Int("events.count", len(valid)),
		attribute.String("messaging.system", "kafka"),
		attribute.String("messaging.destination.name", p.topic),
	))
	defer span.End()

	traceHdr := tracing.InjectTrace(bctx, map[string][]byte{})

	recs := make([]*kgo.Record, 0, len(valid))
	recIdx := make([]int, 0, len(valid)) // индекс записи → индекс события батча
	for _, i := range valid {
		hdrs := make([]kgo.RecordHeader, 0, len(traceHdr)+1)
		for kk, v := range traceHdr {
			hdrs = append(hdrs, kgo.RecordHeader{Key: kk, Value: v})
		}
		hdrs = append(hdrs, kgo.RecordHeader{
			Key:   HeaderEventID,
			Value: []byte(eventID(events[i])),
		})
		recs = append(recs, &kgo.Record{
			Topic:   p.topic,
			Key:     []byte(sources[i]),
			Headers: hdrs,
			Value:   events[i],
		})
		recIdx = append(recIdx, i)
	}

	// Фаза 3: ОДИН синхронный продюс на батч (и одна группировка до этого,
	// и один ProduceSync после «Фазы 3» на событие в цикле через Publish,
	// затем — по ProduceSync на группу в publishGrouped; обе итерации давали
	// десятки последовательных раунд-трипов на батч, что и раздувало
	// p50/p99 под нагрузкой).
	var lastResults []kgo.ProduceResult
	op := func() error {
		// Свежий дедлайн на каждую попытку: RecordDeliveryTimeout в
		// kgo-клиенте страхует in-flight записи, этот таймаут страхует
		// ожидание acks сверху. Сырая ошибка — чтобы классификатор видел
		// исходную причину без обёрток.
		attemptCtx, cancel := context.WithTimeout(bctx, produceRequestTimeout)
		defer cancel()

		results := p.client.ProduceSync(attemptCtx, recs...)
		lastResults = results
		var firstErr error
		for _, pr := range results {
			if pr.Err != nil && firstErr == nil {
				firstErr = pr.Err
			}
		}
		if firstErr != nil {
			// Отменённая идемпотентная запись могла быть обработана
			// брокером, а могла и не дойти: внутренний счётчик sequence
			// теперь ненадёжен, следующая попытка может упереться в
			// OUT_OF_ORDER_SEQUENCE. Сбрасываем состояние продюсера
			// по топику — штатный механизм franz-go для этого случая.
			p.client.PurgeTopicsFromProducing(p.topic)
		}
		return firstErr
	}

	if err := p.policy.Run(bctx, op, isNetRetriable); err != nil {
		span.SetStatus(codes.Error, err.Error())
		// Ретраи исчерпаны. Если последняя попытка вернула результаты —
		// раскладываем ошибки per-record: записи с ack попадают в Published,
		// остальные — в Err (точность выше прежней групповой «упала вся
		// группа»). Если результатов нет (отмена/ошибка до sync) — вся
		// батч-ошибка в каждый валидный индекс, как раньше.
		if len(lastResults) == len(recs) {
			for r, pr := range lastResults {
				i := recIdx[r]
				if pr.Err != nil {
					statuses[i] = BatchStatus{Index: i, Err: fmt.Errorf("produce: запись в топик %q: %w", p.topic, pr.Err)}
					continue
				}
				statuses[i] = BatchStatus{Index: i}
			}
			return statuses, nil
		}
		for _, i := range valid {
			statuses[i] = BatchStatus{Index: i, Err: fmt.Errorf("produce: запись в топик %q: %w", p.topic, err)}
		}
		return statuses, nil
	}

	for _, i := range valid {
		statuses[i] = BatchStatus{Index: i}
	}
	return statuses, nil
}

// PublishBatch — публикация одной группы (прежний контракт). Обёртка над
// PublishGroups: вся логика — валидация, трейсинг, один ProduceSync,
// ретраи — живёт там.
func (p *Producer) PublishBatch(
	ctx context.Context,
	source string,
	events [][]byte,
) ([]BatchStatus, error) {
	return p.PublishGroups(ctx, []Group{{Source: source, Events: events}})
}

// eventID достаёт id из УЖЕ провалидированного события для заголовка
// HeaderEventID (П4). Ошибка разбора здесь невозможна: ValidateJSON
// гарантирует валидный JSON с непустым id.
func eventID(raw []byte) string {
	var ev struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(raw, &ev)
	return ev.ID
}

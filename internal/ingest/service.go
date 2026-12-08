// Package ingest — gRPC-граница публикации: приём событий по контракту v1
// и передача их продюсеру с сохранением per-index семантики батча.
package ingest

import (
	"context"
	"encoding/json"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/johnbykov1989/eventpipe/internal/eventpipev1"
	"github.com/johnbykov1989/eventpipe/internal/obs/metrics"
	"github.com/johnbykov1989/eventpipe/internal/produce"
)

// Service — фасад публикации поверх produce.Producer.
// Нулевое значение не пригодно к работе: методы fail-closed.
type Service struct {
	producer *produce.Producer

	// metrics — счётчик ep_ingested_total (П8). nil допустим:
	// Health-only режим и существующие тесты работают как раньше.
	metrics *metrics.IngestedCounter

	// lat — гистограмма ep_publish_latency_seconds (П24). nil допустим:
	// Health-only режим и старые тесты без замера длительности.
	lat *metrics.PublishLatency
}

// NewService собирает границу публикации. Продюсер уже сконфигурирован
// из config.Kafka (П4) и прошёл fail-fast проверку в NewProducer.
func NewService(p *produce.Producer) *Service {
	return &Service{producer: p}
}

// WithMetrics подключает счётчик публикаций (П8). Возвращает тот же
// *Service — для цепочки в wiring. nil отключает счётчик.
func (s *Service) WithMetrics(c *metrics.IngestedCounter) *Service {
	s.metrics = c
	return s
}

// WithLatency подключает гистограмму длительности публикации (П24).
// Возвращает тот же *Service — для цепочки в wiring. nil отключает замер.
func (s *Service) WithLatency(h *metrics.PublishLatency) *Service {
	s.lat = h
	return s
}

// PublishBatch — реализация rpc PublishBatch (П6).
//
// Контракт:
//   - батч от 1 до MaxBatchSize событий; нарушения лимитов — INVALID_ARGUMENT
//     ДО любой публикации (fail-closed на границе, а не Internal продюсера);
//   - statuses[i] соответствует events[i] по индексу;
//   - ok=true — событие опубликовано (acks=all, П4);
//   - ok=false, error заполнен — причина в человекочитаемом виде: как
//     валидация (П1), так и ошибка продюсера/брокера; контракт различает
//     их текстом, а не кодом (в proto нет enum статусов).
func (s *Service) PublishBatch(
	ctx context.Context,
	req *eventpipev1.PublishBatchRequest,
) (*eventpipev1.PublishBatchResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if len(req.Events) == 0 {
		return nil, status.Error(codes.InvalidArgument, "batch must contain at least 1 event")
	}
	if len(req.Events) > produce.MaxBatchSize {
		return nil, status.Errorf(codes.InvalidArgument,
			"batch of %d events exceeds limit of %d", len(req.Events), produce.MaxBatchSize)
	}

	// → produce.PublishBatch: валидация per-event (П1) + публикация валидных
	// (П4: idempotent, acks=all) + per-index статусы, включая backpressure.
	statuses, err := s.publishGrouped(ctx, req.Events)
	if err != nil {
		// ErrBatchTooLarge сюда не доходит (отфильтрован выше); остальное —
		// проблемы инфраструктуры: Internal, но клиенту отдаём причину.
		return nil, status.Errorf(codes.Internal, "publish batch: %v", err)
	}

	return &eventpipev1.PublishBatchResponse{
		Statuses: mapStatuses(statuses),
	}, nil
}

// publishGrouped — мост между контрактом v1 и продюсером. В proto-запросе
// поля source нет (ДОПУЩЕНИЕ из П7), а продюсер требует один source на батч
// как ключ партиции. Группируем события по type (события одного типа
// сохраняют порядок в одной партиции) и публикуем каждую группу отдельным
// вызовом PublishBatch. Статусы переставляются обратно в порядок входа,
// чтобы per-index семантика П6 не зависела от разбиения на группы.
func (s *Service) publishGrouped(ctx context.Context, events []*eventpipev1.Event) ([]produce.BatchStatus, error) {
	payloads := eventsJSON(events)

	// Группы в порядке первого вхождения type — детерминированный порядок
	// вызовов при одинаковом входе. nil-событие даёт пустой type: геттер
	// proto nil-safe, а пустой type бракует валидатор П1 уже внутри продюсера.
	groupOf := make(map[string]int, len(events))
	var groupSrc []string
	var groupIdx [][]int
	for i, ev := range events {
		src := ""
		if ev != nil {
			src = ev.GetType()
		}
		g, ok := groupOf[src]
		if !ok {
			g = len(groupSrc)
			groupOf[src] = g
			groupSrc = append(groupSrc, src)
			groupIdx = append(groupIdx, nil)
		}
		groupIdx[g] = append(groupIdx[g], i)
	}

	out := make([]produce.BatchStatus, len(events))
	for g, src := range groupSrc {
		idxs := groupIdx[g]
		group := make([][]byte, len(idxs))
		for k, i := range idxs {
			group[k] = payloads[i]
		}

		// П24: замер длительности публикации группы — по итогу вызова
		// (включая ретраи П5), до разборов err: неудачная публикация тоже
		// время клиента заняла — она в гистограмме, а не «исчезла молча».
		start := time.Now()
		sts, err := s.producer.PublishBatch(ctx, src, group)
		if s.lat != nil {
			s.lat.Observe(time.Since(start).Seconds())
		}
		if err != nil {
			// Batch-ошибка (инфраструктура): не опубликовано ничего —
			// вся группа идёт в err (П8), затем err наверх: граница
			// маппит в Internal.
			if s.metrics != nil {
				for range group {
					s.metrics.IncErr()
				}
			}
			return nil, err
		}
		for k, st := range sts {
			i := idxs[k]
			out[i] = produce.BatchStatus{Index: i, Err: st.Err}
			// П8: инкремент — один раз на событие по итогу публикации
			// (после ретрай-политики П5), не на каждой попытке.
			if s.metrics != nil {
				if st.Err != nil {
					s.metrics.IncErr()
				} else {
					s.metrics.IncOK()
				}
			}
		}
	}
	return out, nil
}

// eventsJSON — единственное место перевода proto.Event → проводной JSON,
// который ждёт eventpipev1.ValidateJSON: id, type, payload, metadata.
// Невалидный payload в bytes не может быть вписан в JSON-обёртку — такое
// событие превращается в nil и бракуется валидатором как ErrBadPayloadJSON.
func eventsJSON(events []*eventpipev1.Event) [][]byte {
	out := make([][]byte, len(events))
	for i, ev := range events {
		out[i] = marshalEvent(ev)
	}
	return out
}

func marshalEvent(ev *eventpipev1.Event) []byte {
	if ev == nil {
		return nil // ValidateJSON(nil) → ErrBadPayloadJSON → ok=false
	}
	wire := struct {
		ID       string            `json:"id"`
		Type     string            `json:"type"`
		Payload  json.RawMessage   `json:"payload"`
		Metadata map[string]string `json:"metadata,omitempty"`
	}{
		ID:       ev.GetId(),
		Type:     ev.GetType(),
		Payload:  json.RawMessage(ev.GetPayload()),
		Metadata: ev.GetMetadata(),
	}
	b, err := json.Marshal(wire)
	if err != nil {
		return nil // невалидный payload — бракуем на границе
	}
	return b
}

// mapStatuses — единственное место перевода produce.BatchStatus → proto.
// ok=false всегда сопровождается error: клиент должен понимать, ЧТО не так
// (П1), а не получать молчаливый отказ. partition/offset в прото заполнены
// нулями: текущий produce.Publish не возвращает позицию записи; это
// осознанное сужение, поля контракта не ломаются.
func mapStatuses(statuses []produce.BatchStatus) []*eventpipev1.PublishStatus {
	out := make([]*eventpipev1.PublishStatus, len(statuses))
	for i, st := range statuses {
		ps := &eventpipev1.PublishStatus{
			Index: int64(st.Index),
			Ok:    st.Err == nil,
		}
		if st.Err != nil {
			ps.Error = st.Err.Error()
		}
		out[i] = ps
	}
	return out
}

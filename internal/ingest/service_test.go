package ingest_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/johnbykov1989/eventpipe/internal/eventpipev1" // сгенерированный код П1, руками не правим
	"github.com/johnbykov1989/eventpipe/testkit"
)

// TestGRPC_PublishBatch_PartialValidation — П6, gRPC-уровень.
//
// Сценарий против РЕАЛЬНОГО gRPC-сервера + РЕАЛЬНОГО Kafka (real-only, без моков):
//  1. поднимаем ingestd целиком (service.go: interceptors П2/П3, валидатор П1, продюсер П4);
//  2. PublishBatch из 10 событий, №5 битый (пустой id — фикстура П1);
//  3. ответ: ровно 10 per-index статусов — 9 ok, №5 rejected с причиной валидации;
//  4. чтение обратно из Kafka: ровно 9 событий, битого нет.
//
// Отличие от producer-теста: здесь проверяется ПУТЬ — gRPC-запрос → сервис →
// валидатор → продюсер → брокер, и маппинг статусов в proto-ответ.
func TestGRPC_PublishBatch_PartialValidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	// Реальный сервер на реальном порту — как в П2 (Health) и П4 (Publish).
	// Хелпер возвращает: клиент gRPC, run-ID топик продюсера, cleanup.
	client, topic, closeSrv := startIngestWithKafka(t)
	defer closeSrv()

	reader, err := kgo.NewClient(
		kgo.SeedBrokers(testkit.KafkaBrokers(t)...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup("grpc-readback-"+testkit.RunID(t)),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	require.NoError(t, err)
	defer reader.Close()

	// 10 событий по контракту v1: id, type, payload — валидный JSON.
	// №5 (индекс 4) битый — пустой id → валидатор П1 бракует.
	events := make([]*eventpipev1.Event, 10)
	for i := range events {
		id := fmt.Sprintf("ev-%02d", i)
		if i == 4 {
			id = "" // №5: пустой id — валидатор П1 бракует
		}
		events[i] = &eventpipev1.Event{
			Id:      id,
			Type:    "test",
			Payload: []byte(`{"k":"v"}`),
		}
	}

	// Акт: реальный gRPC-вызов PublishBatch.
	resp, err := client.PublishBatch(ctx, &eventpipev1.PublishBatchRequest{
		Events: events,
	})
	require.NoError(t, err, "батч в лимите, вызов не должен падать уровнем RPC")
	require.Len(t, resp.Statuses, 10, "per-index статус на каждое входное событие")

	// Per-index статусы в proto-ответе (PublishStatus: ok + error, П6).
	for i, st := range resp.Statuses {
		require.Equal(t, int64(i), st.Index, "порядок статусов совпадает с порядком входа")
		if i == 4 {
			require.False(t, st.Ok, "событие №5 должно быть rejected")
			require.NotEmpty(t, st.Error, "причина должна быть человекочитаемой для клиента")
			require.Contains(t, st.Error, "id", "причина — валидация id (П1), не ошибка продюсера")
		} else {
			require.True(t, st.Ok, "событие №%d должно быть опубликовано: %s", i+1, st.Error)
		}
	}

	// Читаем обратно из реального Kafka: ровно 9 валидных событий.
	var got []string
	require.NoError(t, testkit.Poll(ctx, t, 20*time.Second, func() bool {
		fetches := reader.PollRecords(ctx, 10)
		if fetches.Err() != nil {
			t.Fatalf("ошибка чтения обратно: %v", fetches.Err())
		}
		fetches.EachRecord(func(r *kgo.Record) {
			got = append(got, string(r.Value))
		})
		return len(got) == 9
	}), "ожидали 9 событий в Kafka, прочитано %d", len(got))

	require.Len(t, got, 9)
	for _, rec := range got {
		require.NotContains(t, rec, `"id":""`,
			"битое событие №5 не должно попасть в Kafka ни в каком виде")
	}
}

// TestGRPC_PublishBatch_TooLarge — fail-closed на gRPC-границе: батч сверх лимита 100
// отвергается целиком с кодом INVALID_ARGUMENT, ничего не публикуется.
// Продюсер уже проверяет это (batch.go), но на границе клиенту нужен
// внятный код ошибки, а не внутренняя ошибка продюсера.
func TestGRPC_PublishBatch_TooLarge(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, _, closeSrv := startIngestWithKafka(t)
	defer closeSrv()

	events := make([]*eventpipev1.Event, 101) // MaxBatchSize + 1
	for i := range events {
		events[i] = &eventpipev1.Event{
			Id:      fmt.Sprintf("big-%02d", i),
			Type:    "test",
			Payload: []byte(`{"k":"v"}`),
		}
	}

	resp, err := client.PublishBatch(ctx, &eventpipev1.PublishBatchRequest{Events: events})

	require.Error(t, err, "батч сверх лимита должен быть отвергнут на границе")
	require.Nil(t, resp, "при отказе батча ответа со статусами быть не должно")
	require.Equal(t, codes.InvalidArgument, status.Code(err),
		"ожидаем код INVALID_ARGUMENT, got: %v", err)
}

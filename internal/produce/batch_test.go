package produce

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/johnbykov1989/eventpipe/internal/eventpipev1"
	"github.com/johnbykov1989/eventpipe/testkit"
)

// TestPublishBatch_PartialValidation — П6, producer-уровень.
//
// Сценарий против РЕАЛЬНОГО Kafka (real-only, никаких моков):
//  1. батч из 10 событий, №5 битый (пустой id — фикстура П1);
//  2. PublishBatch → ровно 10 статусов по индексам: 9 Published, №5 rejected;
//  3. из Kafka обратно читается ровно 9 событий, битого там нет.
func TestPublishBatch_PartialValidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Реальный брокер (правила 3/6, testkit). newTestProducer уже создаёт
	// изолированный топик с run ID и чистит за собой.
	brokers := testkit.KafkaBrokers(t)
	prod := newTestProducer(t) // П4-хелпер: testCfg + топик + CreateTopic внутри
	defer prod.Close()

	topic := prod.Topic() // тот же топик, что настроен в продюсере

	// Отдельный клиент для чтения обратно — тот же кластер, своя группа с run ID.
	reader, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup("readback-"+testkit.RunID(t)),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	require.NoError(t, err)
	defer reader.Close()

	// 10 событий по правилам валидации П1 (eventpipev1.ValidateJSON):
	// обязательные id и type, payload — валидный JSON.
	// №5 (индекс 4) битый — пустой id → eventpipev1.ErrEmptyID.
	source := "batch-" + testkit.RunID(t)
	events := make([][]byte, 10)
	for i := range events {
		id := fmt.Sprintf("ev-%02d", i)
		if i == 4 {
			id = "" // пустой id — валидатор бракует (П1)
		}
		events[i] = []byte(fmt.Sprintf(
			`{"id":%q,"type":"test","source":%q,"payload":{"k":"v"}}`, id, source))
	}

	// Акт.
	statuses, err := prod.PublishBatch(ctx, source, events)
	require.NoError(t, err, "батч в лимите, сама публикация не должна падать")
	require.Len(t, statuses, 10, "ровно один статус на каждое входное событие")

	// Per-index статусы: №5 rejected по ошибке валидации, остальные Published.
	for i, st := range statuses {
		require.Equal(t, i, st.Index, "порядок статусов совпадает с порядком входа")
		if i == 4 {
			require.Error(t, st.Err, "событие №5 должно быть rejected")
			require.True(t, errors.Is(st.Err, eventpipev1.ErrEmptyID),
				"причина — валидация id, а не ошибка продюсера: %v", st.Err)
		} else {
			require.NoError(t, st.Err, "событие №%d должно быть опубликовано", i+1)
		}
	}

	// Читаем обратно: ровно 9 событий, битого нет.
	var got []string
	require.NoError(t, testkit.Poll(ctx, t, 15*time.Second, func() bool {
		fetches := reader.PollRecords(ctx, 10)
		if fetches.Err() != nil {
			t.Fatalf("ошибка чтения обратно: %v", fetches.Err())
		}
		fetches.EachRecord(func(r *kgo.Record) {
			got = append(got, string(r.Value))
		})
		return len(got) == 9
	}), "ожидали 9 событий в Kafka, получили %d", len(got))

	require.Len(t, got, 9)
	require.NotContains(t, got, string(events[4]),
		"битое событие №5 не должно попасть в Kafka ни в каком виде")
}

// TestPublishBatch_TooLarge — fail-closed: батч сверх лимита отклоняется целиком,
// ничего не публикуется, ErrBatchTooLarge оборачивается и различим через errors.Is.
// События намеренно валидные: проверяем именно лимит, а не валидацию.
func TestPublishBatch_TooLarge(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	prod := newTestProducer(t)
	defer prod.Close()

	source := "toobig-" + testkit.RunID(t)

	tooMany := make([][]byte, MaxBatchSize+1)
	for i := range tooMany {
		id := fmt.Sprintf("big-%02d", i)
		tooMany[i] = []byte(fmt.Sprintf(
			`{"id":%q,"type":"test","payload":{"k":"v"}}`, id))
	}

	statuses, err := prod.PublishBatch(ctx, source, tooMany)
	require.Nil(t, statuses, "при отказе батча статусов быть не должно")
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrBatchTooLarge), "ожидаем именно ErrBatchTooLarge, got: %v", err)
}

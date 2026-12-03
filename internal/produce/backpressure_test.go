package produce

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/johnbykov1989/eventpipe/testkit"
)

// TestPublishBatch_Backpressure — П6 против реального Kafka:
// маленький буфер + поток событий больше буфера. Проверяем:
//  1. PublishBatch не зависает: завершается в пределах дедлайна ctx;
//  2. len(statuses) == len(events), каждый не-ok статус имеет причину;
//  3. число ok-статусов совпадает с реально прочитанным из Kafka.
//
// Семантика переполнения буфера (блокировка Publish или ErrMaxBuffered)
// сознательно не завязана на конкретное поведение: инвариант один —
// ok-события ровно те, что легли в топик.
func TestPublishBatch_Backpressure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	brokers := testkit.KafkaBrokers(t)

	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(t, err)
	defer cl.Close()

	topic := newTestTopic(t, kadm.NewClient(cl))

	// Маленький буфер — остальное производственный профиль (acks=all, idempotent).
	cfg := testCfg(brokers, topic)
	cfg.Producer.MaxBufferedRecords = 5

	prod, err := NewProducer(cfg)
	require.NoError(t, err)
	defer prod.Close()

	const total = 50
	events := make([][]byte, total)
	for i := range events {
		events[i] = []byte(fmt.Sprintf(
			`{"id":"bp-%02d","type":"test","payload":{"n":%d}}`, i, i))
	}

	statuses, err := prod.PublishBatch(ctx, "backpressure", events)
	require.NoError(t, err, "сам вызов не падает уровнем ошибки — только per-index статусы")
	require.Len(t, statuses, total, "ровно один статус на каждое входное событие")

	okCount := 0
	for i, st := range statuses {
		require.Equal(t, i, st.Index, "порядок статусов совпадает с порядком входа")
		if st.Err == nil {
			okCount++
		} else {
			require.NotEmpty(t, st.Err.Error(), "у не-ok статуса должна быть причина")
		}
	}
	require.NotZero(t, okCount, "брокер жив — часть событий должна опубликоваться")

	// Readback: число событий в топике == число ok-статусов.
	reader, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup("bp-readback-"+testkit.RunID(t)),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	require.NoError(t, err)
	defer reader.Close()

	var got int
	require.NoError(t, testkit.Poll(ctx, t, 60*time.Second, func() bool {
		fetches := reader.PollRecords(ctx, 100)
		if fetches.Err() != nil {
			t.Fatalf("ошибка чтения обратно: %v", fetches.Err())
		}
		got += fetches.NumRecords()
		return got == okCount
	}), "ожидали %d событий, прочитано %d", okCount, got)
}

// dlq_writer_test.go — П19: писатель DLQ против реального Kafka
// (правила 1/3/4: real-only, изоляция, реальный отказ).
//
// Проверяется факт: заголовки-причины доезжают на проводе 1:1, тело —
// сырой payload без ретуши, ключ — source (партиционер FNV-1a);
// fail-closed-инварианты (пустая причина, причина без исходной ошибки,
// пустой конструктор) отклоняются ДО публикации — в DLQ не попадает
// ничего. Чтение — реальный консюмер с polling по дедлайну (правило 6),
// не мгновенные предположения.
//
// Изоляция: свой топик на тест с уникальным run-суффиксом; клиенты
// закрываются t.Cleanup.
//
// NB (долг П19): kafkaBrokers/pollOne/isTransientFetchErr дублируются
// в consume_test — после зелёного перегона вычистить в testkit
// (там уже есть CreateTopic).
package produce

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/johnbykov1989/eventpipe/internal/consume"
	"github.com/johnbykov1989/eventpipe/testkit"
)

// kafkaBrokers — точка подключения к реальному Kafka: env-переменные
// с fallback на дев-стенд (тот же паттерн, что TEST_REDIS_ADDR в П16).
// В CI подставляется сервисом Kafka.
func kafkaBrokers(t *testing.T) []string {
	t.Helper()
	for _, env := range []string{"TEST_KAFKA_BROKERS", "EVENTPIPE_KAFKA_ADDR", "KAFKA_ADDR"} {
		if v := os.Getenv(env); v != "" {
			return strings.Split(v, ",")
		}
	}
	return []string{"localhost:9092"}
}

// pollOne — реальный читатель DLQ-топика с polling по дедлайну (правило 6):
// ждём до wait; возврат nil — за окно не пришло ни одной записи.
func pollOne(t *testing.T, ctx context.Context, brokers []string, topic string, wait time.Duration) *kgo.Record {
	t.Helper()

	reader, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableFetchSessions(), // изоляция: без записей состояния группы
	)
	require.NoError(t, err)
	defer reader.Close()

	deadline := time.Now().Add(wait)
	for time.Now().Before(deadline) {
		pollCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		fetch := reader.PollRecords(pollCtx, 1)
		cancel()
		for _, tpErr := range fetch.Errors() {
			// Транзиентные ошибки прогрева (клиентский уровень Topic="",
			// UnknownTopicOrPartition после CreateTopic — метаданные
			// разъезжаются) — не отказ данных: цикл до дедлайна.
			if tpErr.Topic == "" || isTransientFetchErr(tpErr.Err) {
				continue
			}
			require.NoError(t, fmt.Errorf("poll %s/%d: %w", tpErr.Topic, tpErr.Partition, tpErr.Err),
				"реальный отказ чтения DLQ, не таймаут")
		}
		var rec *kgo.Record
		fetch.EachRecord(func(r *kgo.Record) { rec = r })
		if rec != nil {
			return rec
		}
	}
	return nil
}

// isTransientFetchErr — ошибки первичного подключения и разъезжающихся
// метаданных после CreateTopic. Фильтр по имени кода Kafka — имена
// стабилизированы протоколом; типовой матчинг kerr не использован,
// чтобы не зависеть от версии API franz-go. Всё прочее (corrupt record
// и т.п.) — реальный отказ чтения: fail по правилу real-only.
func isTransientFetchErr(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	return strings.Contains(err.Error(), "UNKNOWN_TOPIC_OR_PARTITION")
}

// TestDLQWriter_HeadersRoundtrip — публикация в events.dlq через
// реальный Kafka: заголовки-причины 1:1, тело — payload, ключ — source.
func TestDLQWriter_HeadersRoundtrip(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	brokers := kafkaBrokers(t)
	topic := fmt.Sprintf("ep-dlq-wr-%d", time.Now().UnixNano())
	testkit.CreateTopic(ctx, t, brokers, topic, 1)

	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(t, err)
	t.Cleanup(client.Close)

	w, err := NewDLQWriter(client, topic)
	require.NoError(t, err)

	const payload = `{"id":"poison-1","type":"order.created","payload":"b64payload","metadata":{"v":7}}`
	cause := consume.DLQCause{
		Reason:    consume.DLQReasonUnknownSchema,
		Err:       fmt.Errorf("decode: неизвестная версия схемы 7"),
		Source:    "orders",
		Topic:     "events",
		Partition: 2,
		Offset:    12345,
		Attempts:  3,
	}
	require.NoError(t, w.Write(ctx, []byte(payload), cause))

	rec := pollOne(t, ctx, brokers, topic, 10*time.Second)
	require.NotNil(t, rec, "запись не дошла в DLQ за 10s (правило 6)")

	require.Equal(t, topic, rec.Topic)
	require.Equal(t, cause.Source, string(rec.Key), "ключ — source (партиционер FNV-1a)")
	require.Equal(t, payload, string(rec.Value), "тело — сырой payload без ретуши")

	got := make(map[string]string, len(rec.Headers))
	for _, h := range rec.Headers {
		got[h.Key] = string(h.Value)
	}
	require.Equal(t, cause.Reason, got["dlq_reason"])
	require.Equal(t, cause.Source, got["dlq_source"])
	require.Contains(t, got["dlq_error"], "неизвестная версия схемы 7",
		"исходная ошибка доезжает в заголовок (включая wrapped-текст)")
	require.Equal(t, "3", got["dlq_attempts"])
	require.Equal(t, cause.Topic, got["dlq_orig_topic"])
	require.Equal(t, "2", got["dlq_partition"])
	require.Equal(t, "12345", got["dlq_offset"])
}

// TestDLQWriter_FailClosed — инварианты до публикации: пустая причина
// и причина без исходной ошибки отклоняются без записи в Kafka;
// пустой конструктор запрещён.
func TestDLQWriter_FailClosed(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	brokers := kafkaBrokers(t)
	topic := fmt.Sprintf("ep-dlq-fc-%d", time.Now().UnixNano())
	testkit.CreateTopic(ctx, t, brokers, topic, 1)

	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(t, err)
	t.Cleanup(client.Close)

	// Fail-closed конструктор: без клиента, без топика.
	_, err = NewDLQWriter(nil, topic)
	require.Error(t, err, "писатель без kafka-клиента не создаётся")

	_, err = NewDLQWriter(client, "")
	require.Error(t, err, "писатель без топика не создаётся")

	w, err := NewDLQWriter(client, topic)
	require.NoError(t, err)

	// Пустая причина — отклонение до публикации.
	err = w.Write(ctx, []byte("x"), consume.DLQCause{
		Err: errors.New("e"), Topic: "events", Partition: 0, Offset: 1,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "reason пуст")

	// Причина без исходной ошибки — отклонение до публикации.
	err = w.Write(ctx, []byte("x"), consume.DLQCause{
		Reason: consume.DLQReasonDecode, Topic: "events", Partition: 0, Offset: 1,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "без исходной ошибки")

	// В DLQ не попало ничего: polling до дедлайна, не мгновенная
	// проверка (правило 6). Окно короче roundtrip-теста —
	// инвариант «отсутствие записи».
	rec := pollOne(t, ctx, brokers, topic, 3*time.Second)
	require.Nil(t, rec, "fail-closed-причины не должны попадать в DLQ")
}

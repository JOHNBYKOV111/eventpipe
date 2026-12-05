// poison_test.go — П19: судьба ядовитой записи — ретрай (redelivery) до
// max_retries, затем events.dlq с заголовками-причинами; потоки poison
// не блокируют друг друга.
//
// Правило 2 (расщепление): чистая логика порога — реальный PoisonQueue
// против реального Kafka через реальный produce.DLQWriter (реальная
// публикация; свой real-тест — produce/dlq_writer_test.go, так что
// real-дубль есть, правило 7 соблюдено). Счётчик попыток — реальный
// ределивери-паттерн: каждый вызов OnPoison = одна обработка записи.
//
// DoD-тест смешанного батча — TestConsumer_PoisonAndNormal: реальный путь
// consume.New → runWorker → poisonToDLQ → events.dlq (вживление П19
// завершено). Handler в тесте — коллектор вместо БД: путь store
// доказан П14, DoD фокусируется на DLQ-слое.
//
// -race обязателен: параллельные poison'ы разных адресов не должны
// гоняться за счётчиком (правило 9).
//
// NB (долг П19): kafkaBrokers/pollOne/isTransientFetchErr дублируются
// в produce/dlq_writer_test.go — после зелёного перегона вычистить
// в testkit (там уже есть CreateTopic).
package consume_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/johnbykov1989/eventpipe/internal/consume"
	"github.com/johnbykov1989/eventpipe/internal/produce"
	"github.com/johnbykov1989/eventpipe/internal/retry"
	"github.com/johnbykov1989/eventpipe/testkit"
)

// kafkaBrokers — точка подключения к реальному Kafka: env с fallback
// на дев-стенд (паттерн TEST_REDIS_ADDR из П16).
// NB: если в testkit есть канонический хелпер брокеров П13/П15 — заменить
// сюда одну строку, дублировать способы подключения не держим.
func kafkaBrokers(t *testing.T) []string {
	t.Helper()
	for _, env := range []string{"TEST_KAFKA_BROKERS", "EVENTPIPE_KAFKA_ADDR", "KAFKA_ADDR"} {
		if v := os.Getenv(env); v != "" {
			return strings.Split(v, ",")
		}
	}
	return []string{"localhost:9092"}
}

// pollOne — реальный читатель DLQ с polling по дедлайну (правило 6):
// nil — за окно не пришло ни одной записи.
func pollOne(ctx context.Context, t *testing.T, brokers []string, topic string, wait time.Duration) *kgo.Record {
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

// pollAll — прочитать все записи топика (до limit) за окно ожидания:
// прямая сверка «в DLQ ровно ожидаемое», а не «первая запись — ожидаемая».
func pollAll(ctx context.Context, t *testing.T, brokers []string, topic string, wait time.Duration, limit int) []*kgo.Record {
	t.Helper()

	reader, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableFetchSessions(),
	)
	require.NoError(t, err)
	defer reader.Close()

	var out []*kgo.Record
	deadline := time.Now().Add(wait)
	for time.Now().Before(deadline) && len(out) < limit {
		pollCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		fetch := reader.PollRecords(pollCtx, limit-len(out))
		cancel()
		for _, tpErr := range fetch.Errors() {
			if tpErr.Topic == "" || isTransientFetchErr(tpErr.Err) {
				continue
			}
			require.NoError(t, fmt.Errorf("poll %s/%d: %w", tpErr.Topic, tpErr.Partition, tpErr.Err),
				"реальный отказ чтения DLQ, не таймаут")
		}
		fetch.EachRecord(func(r *kgo.Record) { out = append(out, r) })
	}
	return out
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

// poisonPayload — wire-запись с неизвестной версией схемы: реальная
// ветка декодера (П14 + П19-правка версионного gate), а не искусственный
// мусор. schema_version — строкой: Metadata в wireEvent —
// map[string]string, число уронит json.Unmarshal до версионного gate
// и классификация будет DLQReasonDecode, а не UnknownSchema.
func poisonPayload(id string) []byte {
	return []byte(fmt.Sprintf(
		`{"id":%q,"type":"order.created","payload":"aGVsbG8=","metadata":{"schema_version":"99"}}`, id))
}

// TestPoisonQueue_RetriesThenDLQ — полный цикл ядовитой записи против
// реального Kafka: попытки 1..max_retries-1 — ретрай без публикации;
// попытка max_retries — DLQ с честным счётчиком и полным набором
// заголовков; после forget тот же адрес начинает счёт зановo.
func TestPoisonQueue_RetriesThenDLQ(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	brokers := kafkaBrokers(t)
	dlq := fmt.Sprintf("ep-dlq-poison-%d", time.Now().UnixNano())
	testkit.CreateTopic(ctx, t, brokers, dlq, 1)

	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(t, err)
	t.Cleanup(client.Close)

	writer, err := produce.NewDLQWriter(client, dlq)
	require.NoError(t, err)

	q, err := consume.NewPoisonQueue(3, writer)
	require.NoError(t, err)
	require.Equal(t, 3, q.MaxRetries())

	payload := poisonPayload("poison-1")
	baseErr := fmt.Errorf("decode: неизвестная версия схемы 99")
	mkCause := func() consume.DLQCause {
		return consume.NewDLQCause(consume.DLQReasonUnknownSchema, baseErr, "orders", "events", 0, 42)
	}

	// Попытки 1–2: порог не достигнут — ретрай, DLQ пуста.
	for i := 0; i < 2; i++ {
		sent, err := q.OnPoison(ctx, payload, mkCause())
		require.NoError(t, err)
		require.False(t, sent, "попытка %d: порог не достигнут — ретрай", i+1)
	}
	require.Nil(t, pollOne(ctx, t, brokers, dlq, 2*time.Second),
		"до порога DLQ должна быть пуста")

	// Попытка 3 (= max_retries): публикация в DLQ.
	sent, err := q.OnPoison(ctx, payload, mkCause())
	require.NoError(t, err)
	require.True(t, sent, "попытка 3 = max_retries: публикация в DLQ")

	rec := pollOne(ctx, t, brokers, dlq, 10*time.Second)
	require.NotNil(t, rec, "запись не дошла в DLQ за 10s (правило 6)")

	got := make(map[string]string, 7)
	for _, h := range rec.Headers {
		got[h.Key] = string(h.Value)
	}
	require.Equal(t, consume.DLQReasonUnknownSchema, got["dlq_reason"])
	require.Equal(t, "orders", got["dlq_source"])
	require.Contains(t, got["dlq_error"], "неизвестная версия схемы 99",
		"исходная ошибка доезжает в заголовок")
	require.Equal(t, "3", got["dlq_attempts"], "честный счётчик попыток")
	require.Equal(t, "events", got["dlq_orig_topic"])
	require.Equal(t, "0", got["dlq_partition"])
	require.Equal(t, "42", got["dlq_offset"])

	// Счётчик забыт: тот же адрес (topic/partition/offset) после
	// рестарта консюмера получает новый полный цикл, а не мгновенный
	// DLQ (осознанное ограничение v1 — проверяем его факт).
	sent, err = q.OnPoison(ctx, payload, mkCause())
	require.NoError(t, err)
	require.False(t, sent, "после forget счёт начинается с 1")
}

// TestPoisonQueue_ConcurrentIndependent — два ядовитых адреса
// обрабатываются параллельно (правило 9): счётчики независимы, одна
// запись достигла порога — в DLQ ровно её запись; вторая продолжает
// ретраить. -race — обязательный прогон.
func TestPoisonQueue_ConcurrentIndependent(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	brokers := kafkaBrokers(t)
	dlq := fmt.Sprintf("ep-dlq-par-%d", time.Now().UnixNano())
	testkit.CreateTopic(ctx, t, brokers, dlq, 1)

	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(t, err)
	t.Cleanup(client.Close)

	writer, err := produce.NewDLQWriter(client, dlq)
	require.NoError(t, err)

	q, err := consume.NewPoisonQueue(2, writer)
	require.NoError(t, err)

	payloadA := poisonPayload("poison-a")
	payloadB := poisonPayload("poison-b")
	causeA := func() consume.DLQCause {
		return consume.NewDLQCause(consume.DLQReasonUnknownSchema,
			fmt.Errorf("decode: неизвестная версия схемы 99"), "orders", "events", 0, 100)
	}
	causeB := func() consume.DLQCause {
		return consume.NewDLQCause(consume.DLQReasonUnknownSchema,
			fmt.Errorf("decode: неизвестная версия схемы 99"), "payments", "events", 1, 101)
	}

	var wg sync.WaitGroup
	wg.Add(2)

	sentA := make(chan bool, 2)
	go func() {
		defer wg.Done()
		for i := 0; i < 2; i++ { // A: попытка 1 — ретрай, попытка 2 — DLQ
			sent, err := q.OnPoison(ctx, payloadA, causeA())
			require.NoError(t, err)
			sentA <- sent
		}
	}()

	sentB := make(chan bool, 2)
	go func() {
		defer wg.Done()
		sent, err := q.OnPoison(ctx, payloadB, causeB()) // B: только попытка 1
		require.NoError(t, err)
		sentB <- sent
	}()
	wg.Wait()

	require.False(t, <-sentB, "B: одна попытка — ретрай, не DLQ")
	require.False(t, <-sentA, "A: попытка 1 — ретрай")
	require.True(t, <-sentA, "A: попытка 2 = порог — DLQ")

	// В DLQ ровно запись A (offset 100), ни одной от B: pollAll читает
	// весь топик, не только первую запись — прямая сверка «ровно A»,
	// а не «первая запись — A» (правило 6).
	recs := pollAll(ctx, t, brokers, dlq, 3*time.Second, 10)
	require.NotEmpty(t, recs, "запись A должна быть в DLQ (AtStart перечитывает её детерминированно)")
	for _, r := range recs {
		require.Equal(t, "100", string(headerValue(t, r, "dlq_offset")),
			"в DLQ не должно быть записи от B (offset 101)")
	}
}

// TestConsumer_PoisonAndNormal — DoD П19: смешанный батч (1 poison +
// 1 normal) против реального пути консюмера. Проверяемые факты:
//   - нормальное событие доходит до handler, не дожидаясь судьбы poison
//     в том же батче (поток не блокируется);
//   - poison после max_retries попыток — в DLQ с честными заголовками
//     (reason, source, attempts, offset);
//   - poison до handler не доходит — тихое пропускание недопустимо
//     (правило real-only).
func TestConsumer_PoisonAndNormal(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	brokers := kafkaBrokers(t)
	topic := fmt.Sprintf("ep-dod-%d", time.Now().UnixNano())
	dlq := fmt.Sprintf("ep-dod-dlq-%d", time.Now().UnixNano())
	testkit.CreateTopic(ctx, t, brokers, topic, 1)
	testkit.CreateTopic(ctx, t, brokers, dlq, 1)

	const (
		poisonID = "poison-dod"
		normalID = "normal-dod"
	)
	// poison-запись — первая в батче: нормальное событие идёт за ней и
	// обязано дойти до handler, пока poison ретраится в очередь.
	// schema_version строкой в обеих записях (см. poisonPayload).
	poisonRecord := poisonPayload(poisonID)
	normalRecord := []byte(fmt.Sprintf(
		`{"id":%q,"type":"order.created","payload":"aGVsbG8=","metadata":{"schema_version":"1"}}`, normalID))

	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(t, err)
	t.Cleanup(client.Close)
	require.NoError(t, client.ProduceSync(ctx,
		&kgo.Record{Topic: topic, Key: []byte("orders"), Value: poisonRecord},
		&kgo.Record{Topic: topic, Key: []byte("orders"), Value: normalRecord},
	).FirstErr(), "публикация батча в тестовый топик")

	dlqWriter, err := produce.NewDLQWriter(client, dlq)
	require.NoError(t, err)
	q, err := consume.NewPoisonQueue(2, dlqWriter)
	require.NoError(t, err)

	// Коллектор вместо БД: путь store доказан П14; DoD фокусируется на
	// DLQ-слое. Накопление через буферизованный канал: дренаж после
	// остановки консюмера — инвариант «poison не доходит до handler».
	delivered := make(chan consume.Consumed, 10)
	handler := func(ctx context.Context, events []consume.Consumed) error {
		for _, ev := range events {
			select {
			case delivered <- ev:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}

	consumer, err := consume.New(consume.Options{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        fmt.Sprintf("ep-dod-g-%d", time.Now().UnixNano()),
		Handler:        handler,
		Poison:         q,
		PoisonRetry:    retry.NewPolicy(2, 20*time.Millisecond, 60*time.Millisecond, 0.3),
		MaxPollRecords: 10,
	})
	require.NoError(t, err)

	runDone := make(chan error, 1)
	go func() { runDone <- consumer.Run(ctx) }()

	select {
	case ev := <-delivered:
		require.Equal(t, normalID, ev.Event.Id, "до handler дошло нормальное событие")
	case err := <-runDone:
		require.FailNow(t, "Run завершился до доставки normal — вот причина", "run err: %v", err)
	case <-time.After(20 * time.Second):
		select {
		case err := <-runDone:
			require.FailNow(t, "Run завершился с ошибкой до дедлайна", "run err: %v", err)
		default:
			require.FailNow(t, "нормальное событие не дошло до handler за 20s; Run ещё жив")
		}
	}

	// poison уходит в DLQ после max_retries попыток: первая — ретрай,
	// вторая (= max_retries) — публикация. Партиция одна, poison —
	// первая запись: offset 0; attempts в заголовке — честные «2».
	recs := pollAll(ctx, t, brokers, dlq, 10*time.Second, 5)
	require.Len(t, recs, 1, "в DLQ ровно poison-запись")
	dlqRec := recs[0]
	require.Equal(t, consume.DLQReasonUnknownSchema, string(headerValue(t, dlqRec, "dlq_reason")))
	require.Equal(t, "orders", string(headerValue(t, dlqRec, "dlq_source")))
	require.Equal(t, topic, string(headerValue(t, dlqRec, "dlq_orig_topic")))
	require.Equal(t, "0", string(headerValue(t, dlqRec, "dlq_partition")))
	require.Equal(t, "0", string(headerValue(t, dlqRec, "dlq_offset")),
		"offset poison-записи в топике (первая запись)")
	require.Equal(t, "2", string(headerValue(t, dlqRec, "dlq_attempts")),
		"честный счётчик: попыток ровно max_retries")

	// Чистая остановка: Run без ошибки, Close без финального коммита.
	cancel()
	require.NoError(t, <-runDone)
	require.NoError(t, consumer.Close(context.Background()))

	// poison до handler не доходит: дренаж канала после остановки.
	for {
		select {
		case ev := <-delivered:
			require.NotEqual(t, poisonID, ev.Event.Id,
				"poison до handler не доходит — тихое пропускание недопустимо")
		default:
			return
		}
	}
}

// headerValue — заголовок записи по имени (вспомогательное, для точных
// сверок).
func headerValue(t *testing.T, r *kgo.Record, key string) []byte {
	t.Helper()
	for _, h := range r.Headers {
		if h.Key == key {
			return h.Value
		}
	}
	require.FailNow(t, "заголовок не найден: "+key)
	return nil
}

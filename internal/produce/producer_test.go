// Package produce — тесты продюсера против НАСТОЯЩЕЙ Kafka.
// Никаких моков: полный путь «написали — прочитали» — продюсер пишет,
// настоящий franz-go-консюмер читает тот же топик, сверяем ключ, заголовки
// и payload байт-в-байт.
//
// Требует доступный брокер: адрес задаётся переменной окружения
// TEST_KAFKA_BROKERS (например, "localhost:19092" — хаос-compose из репо,
// поднимается скриптом scripts/chaos/chaos.sh).
// Без переменной интеграционные тесты падают с понятным сообщением:
// окружение теперь поднимает скрипт, и «молча пропустить» нельзя — иначе
// CI не заметит сломанное окружение. Мок-брокер здесь не нужен, иначе
// тест перестаёт проверять реальный кластер (acks=all, idempotence, метаданные).
//
// П5: добавлены тесты ретрай-поведения, не требующие брокера —
// валидационные ошибки не ретраются, мёртвый брокер даёт ошибку
// за ограниченное время.
package produce

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/johnbykov1989/eventpipe/internal/config"
)

const (
	// testPollTimeout — дедлайн на весь цикл «написали — прочитали».
	testPollTimeout = 30 * time.Second

	// testProduceTimeout — дедлайн одной Publish (включая acks=all).
	testProduceTimeout = 10 * time.Second
)

// envBrokers — переменная окружения с адресами брокеров для тестов.
const envBrokers = "TEST_KAFKA_BROKERS"

// deadBroker — заведомо недостижимый адрес: порт 1 на loopback.
// dial мгновенно даёт ECONNREFUSED, никакого ожидания по сети.
const deadBroker = "127.0.0.1:1"

// testCfg собирает валидный config.Kafka под тестовый кейс. По умолчанию —
// производственный профиль: acks=all, idempotent, разумный буфер.
func testCfg(brokers []string, topic string) config.Kafka {
	return config.Kafka{
		Brokers:    brokers,
		Topic:      topic,
		Partitions: 3,
		GroupID:    "eventpipe-produce-test",
		Producer: config.Producer{
			MaxBufferedRecords: 10000,
			Acks:               "all",
			Idempotent:         true,
		},
	}
}

// testBrokers возвращает адреса брокеров или FAIL, если их не задали.
// Окружение поднимает scripts/chaos/chaos.sh — его отсутствие это ошибка,
// а не «нет тестов»: без переменной интеграционная проверка не состоялась.
func testBrokers(t *testing.T) []string {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv(envBrokers))
	if raw == "" {
		t.Fatalf("%s не задана: запусти ./scripts/chaos/chaos.sh — он поднимет хаос-compose и задаст брокера", envBrokers)
	}
	parts := strings.Split(raw, ",")
	brokers := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			brokers = append(brokers, p)
		}
	}
	if len(brokers) == 0 {
		t.Fatalf("%s задана пустой: нечего тестировать", envBrokers)
	}
	return brokers
}

// newKafkaAdmin поднимает admin-клиент для управления топиками.
func newKafkaAdmin(t *testing.T, brokers []string) *kadm.Client {
	t.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID("eventpipe-produce-test-admin"),
	)
	if err != nil {
		t.Fatalf("kgo.NewClient(admin): %v", err)
	}
	t.Cleanup(cl.Close)
	return kadm.NewClient(cl)
}

// waitForBroker ждёт готовности кластера: на свежем docker-compose брокер
// может отвечать на TCP, но не на метаданные пару секунд. Без этого ожидания
// тесты flaky при прогоне сразу после docker compose up.
func waitForBroker(t *testing.T, admin *kadm.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testPollTimeout)
	defer cancel()
	for {
		brokers, err := admin.ListBrokers(ctx)
		if err == nil && len(brokers) > 0 {
			return
		}
		lastErr := err
		select {
		case <-ctx.Done():
			t.Fatalf("брокер не ответил за %v: %v", testPollTimeout, lastErr)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// waitForTopic ждёт, пока топик появится в метаданных кластера. CreateTopic
// возвращает успех когда контроллер принял запрос, но метаданные могут не
// успеть распространиться по всем брокерам — без ожидания первый Publish
// получает UNKNOWN_TOPIC_OR_PARTITION.
func waitForTopic(t *testing.T, admin *kadm.Client, topic string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testPollTimeout)
	defer cancel()
	for {
		topics, err := admin.ListTopics(ctx)
		if err == nil {
			for _, lt := range topics {
				if lt.Topic == topic && lt.Err == nil {
					return
				}
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("топик %s не появился в метаданных за %v", topic, testPollTimeout)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// newTestTopic создаёт изолированный топик с уникальным именем: run ID
// защищает от коллизий параллельных прогонов и мусора прошлых запусков.
// Возвращает cleanup: удаляем топик, чтобы не копить мусор в кластере.
func newTestTopic(t *testing.T, admin *kadm.Client) string {
	t.Helper()

	topic := fmt.Sprintf("events-test-%d", time.Now().UnixNano())
	ctx, cancel := context.WithTimeout(context.Background(), testPollTimeout)
	defer cancel()

	resp, err := admin.CreateTopic(ctx, 3, 1, nil, topic)
	if err != nil {
		t.Fatalf("создание топика %s: %v", topic, err)
	}
	if resp.Err != nil {
		t.Fatalf("создание топика %s: %v", topic, resp.Err)
	}

	// Ждём распространения метаданных о топике по всем брокерам.
	// Без этого первый Publish получает UNKNOWN_TOPIC_OR_PARTITION:
	// контроллер принял топик, но брокер, к которому подключился продюсер,
	// ещё не обновил свой кэш метаданных.
	waitForTopic(t, admin, topic)

	t.Cleanup(func() {
		dctx, dcancel := context.WithTimeout(context.Background(), testPollTimeout)
		defer dcancel()
		_, _ = admin.DeleteTopic(dctx, topic)
	})

	return topic
}

// newConsumer поднимает настоящего franz-go-консюмера на тестовом топике.
// ConsumerGroup + OffsetOldest: топик свежий, читаем с самого начала.
// DisableAutoCommit — не коммитим, группа одноразовая на run ID.
func newConsumer(t *testing.T, brokers []string, topic string) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID("eventpipe-produce-test-consumer"),
		kgo.ConsumerGroup(fmt.Sprintf("grp-events-test-%d", time.Now().UnixNano())),
		kgo.DisableAutoCommit(),
		kgo.ConsumeTopics(topic),
		// Топик пустой в момент старта: ждём в полле, а не отдаём ошибку.
		kgo.FetchMaxWait(200*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("kgo.NewClient(consumer): %v", err)
	}
	t.Cleanup(cl.Close)
	return cl
}

// readRecords читает из консюмера n записей или падает по таймауту.
// Сверять нечего, если не всё прочитано — недочитка = фейл, не «наверное ок».
func readRecords(t *testing.T, cl *kgo.Client, n int) []*kgo.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testPollTimeout)
	defer cancel()

	got := make([]*kgo.Record, 0, n)
	for len(got) < n {
		fetches := cl.PollRecords(ctx, n-len(got))
		fetches.EachError(func(_ string, _ int32, err error) {
			t.Fatalf("consumer poll: %v", err)
		})
		if len(fetches.Records()) == 0 {
			if ctx.Err() != nil {
				t.Fatalf("консюмер не получил %d записей за %v (получил %d)", n, testPollTimeout, len(got))
			}
			continue
		}
		fetches.EachRecord(func(r *kgo.Record) {
			got = append(got, r)
		})
	}
	return got
}

// assertRecord — единственная сверка: ключ, заголовки, payload.
func assertRecord(t *testing.T, r *kgo.Record, wantSource, wantEventID string, wantPayload []byte) {
	t.Helper()

	if !bytes.Equal(r.Key, []byte(wantSource)) {
		t.Fatalf("ключ: got %q, want %q (source)", r.Key, wantSource)
	}
	if !bytes.Equal(r.Value, wantPayload) {
		t.Fatalf("payload: got %q, want %q", r.Value, wantPayload)
	}

	var eventID []byte
	for _, h := range r.Headers {
		if h.Key == HeaderEventID {
			eventID = h.Value
			break
		}
	}
	if eventID == nil {
		t.Fatalf("заголовок %q не найден (headers=%v)", HeaderEventID, r.Headers)
	}
	if !bytes.Equal(eventID, []byte(wantEventID)) {
		t.Fatalf("заголовок %q: got %q, want %q", HeaderEventID, eventID, wantEventID)
	}
}

// --- Тесты -----------------------------------------------------------------

// TestPublishAndConsume: главный тест П4 — «написали — прочитали» против
// реальной Kafka. Пишем через Publish, читаем настоящим franz-go-консюмером,
// сверяем ключ (= source), заголовок event_id, payload.
func TestPublishAndConsume(t *testing.T) {
	brokers := testBrokers(t)
	admin := newKafkaAdmin(t, brokers)
	waitForBroker(t, admin)
	topic := newTestTopic(t, admin)

	p, err := NewProducer(testCfg(brokers, topic))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()

	src := "checkout-service"
	evID := "evt-9a2f3c4d-0001"
	payload := []byte(`{"type":"order_created","user_id":"u-42","total":990}`)

	pctx, cancel := context.WithTimeout(context.Background(), testProduceTimeout)
	defer cancel()
	if err := p.Publish(pctx, src, evID, payload); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	consumer := newConsumer(t, brokers, topic)
	records := readRecords(t, consumer, 1)

	assertRecord(t, records[0], src, evID, payload)
}

// TestPublish_OrderInPartition: несколько событий одного источника в один
// партишн сохраняют порядок — свойство, на которое опирается downstream.
func TestPublish_OrderInPartition(t *testing.T) {
	brokers := testBrokers(t)
	admin := newKafkaAdmin(t, brokers)
	waitForBroker(t, admin)
	topic := newTestTopic(t, admin)

	p, err := NewProducer(testCfg(brokers, topic))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()

	const n = 5
	wantIDs := make([]string, 0, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("evt-order-%02d", i)
		wantIDs = append(wantIDs, id)
		pctx, cancel := context.WithTimeout(context.Background(), testProduceTimeout)
		if err := p.Publish(pctx, "same-source", id, []byte(fmt.Sprintf(`{"seq":%d}`, i))); err != nil {
			cancel()
			t.Fatalf("Publish #%d: %v", i, err)
		}
		cancel()
	}

	consumer := newConsumer(t, brokers, topic)
	records := readRecords(t, consumer, n)

	if len(records) != n {
		t.Fatalf("читано %d записей, хочу %d", len(records), n)
	}

	partition := records[0].Partition
	for i, r := range records {
		if r.Partition != partition {
			t.Fatalf("записи одного ключа оказались в разных партишнах: %d и %d",
				partition, r.Partition)
		}
		assertRecord(t, r, "same-source", wantIDs[i], []byte(fmt.Sprintf(`{"seq":%d}`, i)))
	}
	// Порядок внутри партишна: офсеты строго растут.
	for i := 1; i < len(records); i++ {
		if records[i].Offset <= records[i-1].Offset {
			t.Fatalf("порядок нарушен: offset[%d]=%d <= offset[%d]=%d",
				i, records[i].Offset, i-1, records[i-1].Offset)
		}
	}
}

// TestPublish_DistinctSourcesMultiplePartitions: разные источники могут
// попасть в разные партишны (ключ = source). Топик создан с 3 партишнами:
// проверяем, что ключ реально влияет на раскладку (не «всё в 0»).
func TestPublish_DistinctSourcesMultiplePartitions(t *testing.T) {
	brokers := testBrokers(t)
	admin := newKafkaAdmin(t, brokers)
	waitForBroker(t, admin)
	topic := newTestTopic(t, admin)

	p, err := NewProducer(testCfg(brokers, topic))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()

	srcs := []string{"svc-alpha", "svc-beta", "svc-gamma"}
	for i, s := range srcs {
		pctx, cancel := context.WithTimeout(context.Background(), testProduceTimeout)
		if err := p.Publish(pctx, s, fmt.Sprintf("evt-multi-%d", i), []byte("{}")); err != nil {
			cancel()
			t.Fatalf("Publish(%s): %v", s, err)
		}
		cancel()
	}

	consumer := newConsumer(t, brokers, topic)
	records := readRecords(t, consumer, len(srcs))

	seen := make(map[string]int32, len(srcs))
	for _, r := range records {
		seen[string(r.Key)] = r.Partition
	}
	for _, s := range srcs {
		if _, ok := seen[s]; !ok {
			t.Fatalf("не найдено событие от источника %q", s)
		}
	}
	// Хотя бы 2 разных партишна: если ключи ушли в один, партиционирование
	// по ключу не работает — silent bug для downstream-параллелизма.
	partitions := make(map[int32]bool)
	for _, p := range seen {
		partitions[p] = true
	}
	if len(partitions) < 2 {
		t.Fatalf("ожидали ≥2 партишна, got %d: партиционирование по ключу сомнительно", len(partitions))
	}
}

// TestProducer_Ping: реальный брокер достижим — Ping зелёный.
func TestProducer_Ping(t *testing.T) {
	brokers := testBrokers(t)
	p, err := NewProducer(testCfg(brokers, "any-topic-name-for-ping"))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()

	ctx, cancel := context.WithTimeout(context.Background(), testProduceTimeout)
	defer cancel()
	if err := p.Ping(ctx); err != nil {
		t.Fatalf("Ping на живом брокере: %v", err)
	}
}

// TestProducer_Ping_UnreachableBroker: мёртвый брокер → ошибка, не тишина.
// Fail-fast-контракт: продюсер не должен притворяться живым.
// Ping не ретраится по определению: это диагностика, а не доставка.
func TestProducer_Ping_UnreachableBroker(t *testing.T) {
	p, err := NewProducer(testCfg([]string{deadBroker}, "any-topic"))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := p.Ping(ctx); err == nil {
		t.Fatal("Ping на мёртвом брокере вернул nil: fail-fast нарушен")
	}
}

// TestNewProducer_FailClosed: конструктор не принимает мусорный конфиг —
// теперь включая producer-настройки из config.Kafka.
func TestNewProducer_FailClosed(t *testing.T) {
	cases := []struct {
		name    string
		mutator func(*config.Kafka)
	}{
		{"empty_brokers", func(c *config.Kafka) { c.Brokers = nil }},
		{"empty_brokers_slice", func(c *config.Kafka) { c.Brokers = []string{} }},
		{"blank_broker_in_list", func(c *config.Kafka) { c.Brokers = []string{"kafka:9092", "   "} }},
		{"empty_topic", func(c *config.Kafka) { c.Topic = " " }},
		{"zero_buffered_records", func(c *config.Kafka) { c.Producer.MaxBufferedRecords = 0 }},
		{"negative_buffered_records", func(c *config.Kafka) { c.Producer.MaxBufferedRecords = -1 }},
		{"unknown_acks", func(c *config.Kafka) { c.Producer.Acks = "maybe" }},
		{"blank_acks", func(c *config.Kafka) { c.Producer.Acks = "  " }},
		{"idempotent_with_acks_1", func(c *config.Kafka) { c.Producer.Acks = "1" }},
		{"idempotent_with_acks_0", func(c *config.Kafka) { c.Producer.Acks = "0" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testCfg([]string{"kafka:9092"}, "t")
			tc.mutator(&cfg)
			if _, err := NewProducer(cfg); err == nil {
				t.Fatalf("NewProducer(%+v) прошёл, ждали ошибку", cfg)
			}
		})
	}
}

// TestNewProducer_AcceptsConfigVariants: совместимые конфиги конструктор
// принимает — проверяем, что валидатор не перестарался.
func TestNewProducer_AcceptsConfigVariants(t *testing.T) {
	cases := []struct {
		name    string
		mutator func(*config.Kafka)
	}{
		{"acks_1_no_idempotent", func(c *config.Kafka) {
			c.Producer.Acks = "1"
			c.Producer.Idempotent = false
		}},
		{"acks_none_no_idempotent", func(c *config.Kafka) {
			c.Producer.Acks = "0"
			c.Producer.Idempotent = false
		}},
		{"acks_uppercase", func(c *config.Kafka) { c.Producer.Acks = "ALL" }},
		{"acks_with_spaces", func(c *config.Kafka) { c.Producer.Acks = " all " }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testCfg([]string{"kafka:9092"}, "t")
			tc.mutator(&cfg)
			p, err := NewProducer(cfg)
			if err != nil {
				t.Fatalf("NewProducer(%+v): %v", cfg, err)
			}
			p.Close()
		})
	}
}

// TestProducer_NilProducer: нулевое значение Producer fail-closed —
// не пишет в Kafka и не паникует.
func TestProducer_NilProducer(t *testing.T) {
	var p *Producer

	if err := p.Publish(context.Background(), "s", "e", []byte("x")); err == nil {
		t.Fatal("nil Producer.Publish прошёл без ошибки")
	}
	if err := p.Ping(context.Background()); err == nil {
		t.Fatal("nil Producer.Ping прошёл без ошибки")
	}
	p.Close() // не должно паниковать
}

// TestProducer_Publish_FailClosedInputs: Publish не принимает пустые source
// и eventID — downstream не должен получать события без идентификации.
func TestProducer_Publish_FailClosedInputs(t *testing.T) {
	brokers := testBrokers(t)
	admin := newKafkaAdmin(t, brokers)
	waitForBroker(t, admin)
	topic := newTestTopic(t, admin)

	p, err := NewProducer(testCfg(brokers, topic))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()

	cases := []struct {
		name    string
		source  string
		eventID string
	}{
		{"empty_source", "", "evt-x"},
		{"blank_source", "   ", "evt-x"},
		{"empty_eventID", "svc", ""},
		{"blank_eventID", "svc", "   "},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), testProduceTimeout)
			defer cancel()
			if err := p.Publish(ctx, tc.source, tc.eventID, []byte("payload")); err == nil {
				t.Fatalf("Publish(%q, %q) прошёл, ждали ошибку", tc.source, tc.eventID)
			}
		})
	}
}

// TestProducer_Publish_CancelledContext: отменённый контекст — ошибка до
// сетевого вызова, не зависание.
func TestProducer_Publish_CancelledContext(t *testing.T) {
	brokers := testBrokers(t)
	admin := newKafkaAdmin(t, brokers)
	waitForBroker(t, admin)
	topic := newTestTopic(t, admin)

	p, err := NewProducer(testCfg(brokers, topic))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // отменяем сразу

	if err := p.Publish(ctx, "svc", "evt-c", []byte("x")); err == nil {
		t.Fatal("Publish с отменённым контекстом прошёл")
	}
}

// TestProducer_Publish_ValidationNoRetry: валидационные ошибки возвращаются
// мгновенно — ретрай-политика тратит попытки и время бэкапа только на запись,
// а не на ошибки, которые не исправит ожидание. Тест не требует брокера:
// валидация срабатывает раньше любого сетевого вызова, а недостижимый брокер
// гарантирует, что мгновенный возврат — заслуга отсутствия ретрая, а не
// быстрого успеха.
func TestProducer_Publish_ValidationNoRetry(t *testing.T) {
	p, err := NewProducer(testCfg([]string{deadBroker}, "t"))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()

	cases := []struct {
		name    string
		source  string
		eventID string
	}{
		{"empty_source", "", "evt-x"},
		{"blank_source", "   ", "evt-x"},
		{"empty_eventID", "svc", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Now()
			err := p.Publish(context.Background(), tc.source, tc.eventID, []byte("payload"))
			if err == nil {
				t.Fatal("Publish прошёл, ждали ошибку валидации")
			}
			if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
				t.Fatalf("валидация заняла %v — похоже, она ушла в ретраи", elapsed)
			}
		})
	}
}

// TestProducer_Publish_DeadBroker_BoundedFailure: недостижимый брокер —
// Publish возвращает ошибку за ограниченное время и не зависает вечно.
//
// Честная оговорка о нижней границе: franz-go буферизует запись и ретраит
// сам до RecordDeliveryTimeout, поэтому ошибка наверх может прийти и как
// сырая сетевая, и как ErrRecordTimeout. Сколько попыток при этом сделал
// наш Policy (сырую сетевую — 5 с бэкапом, ErrRecordTimeout — без),
// интеграционно проверим в хаос-тестах с toxiproxy: там обрыв живого
// соединения даёт именно сырую net-ошибку. Здесь фиксируем только контракт
// «ошибка есть, время ограничено».
func TestProducer_Publish_DeadBroker_BoundedFailure(t *testing.T) {
	p, err := NewProducer(testCfg([]string{deadBroker}, "t"))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	start := time.Now()
	err = p.Publish(ctx, "svc", "evt-dead", []byte("x"))
	if err == nil {
		t.Fatal("Publish на мёртвом брокере вернул nil: fail-fast нарушен")
	}
	if elapsed := time.Since(start); elapsed > 90*time.Second {
		t.Fatalf("Publish не вернулся за %v: %v", 90*time.Second, elapsed)
	}
}

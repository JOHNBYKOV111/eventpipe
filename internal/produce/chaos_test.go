// Package produce — хаос-тесты П5: реальный брокер + toxiproxy между
// продюсером и кластером.
//
// Запуск:
//
//	./scripts/chaos/chaos.sh
//
// Скрипт поднимает хаос-compose, дожидается готовности брокера и гоняет
// тесты с TEST_KAFKA_BROKERS=localhost:19092 и TEST_TOXIPROXY=http://localhost:8474.
// Ручной эквивалент:
//
//	docker compose -f deploy/docker/docker-compose.chaos.yaml up -d
//	TEST_KAFKA_BROKERS=localhost:19092 \
//	TEST_TOXIPROXY=http://localhost:8474 \
//	go test -count=1 -race -run TestChaos ./internal/produce/
//
// Без переменных тесты падают с понятным сообщением — окружение поднимает
// скрипт, и «молча пропустить» нельзя: иначе CI не заметит сломанное окружение.
//
// Брокер анонсирует 19092 (порт прокси), поэтому весь трафик — через
// toxiproxy; токсики рвут и метаданные, и запись.
//
// ВАЖНО о порядке: прокси (порт 19092) создается ДО любых попыток
// достучаться до брокера — иначе клиент ломится в пустой порт.
package produce

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	toxiproxyclient "github.com/Shopify/toxiproxy/v2/client"
)

// envToxiproxy — адрес API toxiproxy. Дефолт — порт из хаос-compose.
const envToxiproxy = "TEST_TOXIPROXY"

const (
	chaosProxyName = "eventpipe-kafka-test"
	chaosListen    = "0.0.0.0:19092"
	chaosUpstream  = "kafka:9092"
	chaosBroker    = "localhost:19092"
)

// chaosToxiproxy возвращает клиент API toxiproxy (FAIL, если брокера не задали:
// окружение поднимает scripts/chaos/chaos.sh — его отсутствие это ошибка,
// а не «нет тестов»).
func chaosToxiproxy(t *testing.T) *toxiproxyclient.Client {
	t.Helper()
	addr := strings.TrimSpace(os.Getenv(envToxiproxy))
	if addr == "" {
		addr = "http://localhost:8474"
	}
	if strings.TrimSpace(os.Getenv(envBrokers)) == "" {
		t.Fatalf("%s не задана: запусти ./scripts/chaos/chaos.sh — он поднимет хаос-compose и задаст брокера %s=%s", envBrokers, envBrokers, chaosBroker)
	}
	return toxiproxyclient.NewClient(addr)
}

// waitForToxiproxy ждёт готовности API (контейнер мог только что стартовать).
func waitForToxiproxy(t *testing.T, client *toxiproxyclient.Client) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		if _, err := client.Proxies(); err == nil {
			return
		} else {
			lastErr = err
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("toxiproxy API не ответил за 30s: %v", lastErr)
}

// createKafkaProxy поднимает прокси до брокера. Перед созданием убираем
// прокси, оставшийся от упавшего/паниковавшего прогона: t.Cleanup при
// панике по общему таймауту теста не отрабатывает, и повторный запуск
// упирается в HTTP 409 «proxy already exists».
//
// Сам прокси в cleanup НЕ удаляем: небоас-интеграционные тесты пакета
// (TestPublishAndConsume и др.) тоже ходят через 19092 и рассчитывают,
// что порт жив. Полный lifecycle окружения принадлежит
// scripts/chaos/chaos.sh (down -v) — за его пределами подчищает
// stale-удаление перед следующим созданием.
func createKafkaProxy(t *testing.T, client *toxiproxyclient.Client) *toxiproxyclient.Proxy {
	t.Helper()
	if stale, err := client.Proxy(chaosProxyName); err == nil && stale != nil {
		_ = stale.Delete()
	}

	proxy, err := client.CreateProxy(chaosProxyName, chaosListen, chaosUpstream)
	if err != nil {
		t.Fatalf("создание прокси %s (%s → %s): %v", chaosProxyName, chaosListen, chaosUpstream, err)
	}

	// Снимаем все токсики, которые могли остаться после упавшего теста,
	// но сам прокси оставляем: авария одного теста не должна ронять
	// соседние через «повисший» timeout-токсик.
	t.Cleanup(func() {
		toxics, err := proxy.Toxics()
		if err != nil {
			return // best-effort: прокси мог умереть вместе с окружением
		}
		for _, toxic := range toxics {
			_ = proxy.RemoveToxic(toxic.Name)
		}
	})

	return proxy
}

// cutConnection включает токсики timeout в ОБА направления:
// upstream (клиент → брокер) и downstream (брокер → клиент).
// Тип токсика для обрыва связи в toxiproxy называется "timeout", а не "down" или "close":
// API принимает только поддерживаемые типы (timeout, latency, bandwidth, slicer, slow_close).
// Проверено: "down" и "close" дают HTTP 400.
func cutConnection(t *testing.T, proxy *toxiproxyclient.Proxy) {
	t.Helper()
	for _, dir := range []string{"upstream", "downstream"} {
		_, err := proxy.AddToxic("down-"+dir, "timeout", dir, 1.0, toxiproxyclient.Attributes{})
		if err != nil {
			t.Fatalf("включение токсика down-%s: %v", dir, err)
		}
	}
}

// restoreConnection убирает оба токсика: связь восстанавливается целиком.
func restoreConnection(t *testing.T, proxy *toxiproxyclient.Proxy) {
	t.Helper()
	for _, dir := range []string{"upstream", "downstream"} {
		if err := proxy.RemoveToxic("down-" + dir); err != nil {
			t.Fatalf("снятие токсика down-%s: %v", dir, err)
		}
	}
}

// TestChaos_Publish_RecoversDuringRetries — сценарий «отказ до публикации,
// восстановление посреди ретраев». Publish стартует в отрезанную сеть,
// связь возвращается посреди ретраев — и та же публикация доезжает до
// брокера (ретраи Policy или внутренние ретраи kgo). Консюмер читает ровно
// одно событие с правильным event_id: нет ни потери, ни дубля.
func TestChaos_Publish_RecoversDuringRetries(t *testing.T) {
	client := chaosToxiproxy(t)
	waitForToxiproxy(t, client)

	// Порядок критичен: сначала прокси (порт 19092), только потом
	// обращения к брокеру через него.
	proxy := createKafkaProxy(t, client)

	admin := newKafkaAdmin(t, []string{chaosBroker})
	waitForBroker(t, admin)
	topic := newTestTopic(t, admin)

	p, err := NewProducer(testCfg([]string{chaosBroker}, topic))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()

	cutConnection(t, proxy)

	// Даём время токсикам timeout примениться к установленному TCP-соединению.
	// Без этой паузы следующий ProduceRequest может проскочить в окно между
	// cutConnection и реальным применением токсика к сокету.
	time.Sleep(500 * time.Millisecond)

	const src = "chaos-src"
	const evID = "evt-chaos-recover"
	payload := []byte(`{"type":"chaos_probe"}`)

	var pubErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		pubErr = p.Publish(ctx, src, evID, payload)
	}()

	// Даём Publish войти в ретраи, затем восстанавливаем связь.
	// Токсик timeout «зависает» соединение, а не рвёт его с RST, поэтому
	// первая попытка выйдет по внутреннему таймауту franz-go — тест А
	// может занять 5-15 секунд вместо 1.5s, это ожидаемо.
	time.Sleep(1500 * time.Millisecond)
	restoreConnection(t, proxy)
	<-done

	if pubErr != nil {
		t.Fatalf("Publish не восстановился после снятия отказа: %v", pubErr)
	}

	consumer := newConsumer(t, []string{chaosBroker}, topic)
	records := readRecords(t, consumer, 1)
	assertRecord(t, records[0], src, evID, payload)
}

// TestChaos_Publish_EstablishedConnectionBreak — сценарий «обрыв на живом
// соединении». Прогреваем продюсер успешной записью, рвём связь, убеждаемся:
// Publish fail-closed (ошибка за ограниченное время, зависаний нет),
// восстанавливаем — следующая публикация доезжает. В топике ровно два
// события: до и после аварии.
func TestChaos_Publish_EstablishedConnectionBreak(t *testing.T) {
	client := chaosToxiproxy(t)
	waitForToxiproxy(t, client)

	// Порядок критичен: сначала прокси (порт 19092), только потом
	// обращения к брокеру через него.
	proxy := createKafkaProxy(t, client)

	admin := newKafkaAdmin(t, []string{chaosBroker})
	waitForBroker(t, admin)
	topic := newTestTopic(t, admin)

	p, err := NewProducer(testCfg([]string{chaosBroker}, topic))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()

	// 1) Прогрев. Прокси добавляет латентность, и свежесозданный топик
	// пару мгновений не попадает в метаданные брокера, который принимает
	// запись (UNKNOWN_TOPIC_OR_PARTITION) — гонка метаданных, а не баг
	// продюсера, поэтому прогрев повторяем короткими попытками.
	var warmErr error
	for i := 0; i < 20; i++ {
		ctxW, cancelW := context.WithTimeout(context.Background(), testProduceTimeout)
		warmErr = p.Publish(ctxW, "chaos-src", "evt-warm", []byte(`{"seq":0}`))
		cancelW()
		if warmErr == nil {
			break
		}
		if !strings.Contains(warmErr.Error(), "UNKNOWN_TOPIC_OR_PARTITION") {
			break // другая ошибка — падаем честно, гонка тут ни при чём
		}
		time.Sleep(250 * time.Millisecond)
	}
	if warmErr != nil {
		t.Fatalf("прогревочная Publish: %v", warmErr)
	}

	// 2) Рвём связь: Publish обязан вернуть ошибку за ограниченное время
	// (fail-closed, без зависания).
	cutConnection(t, proxy)

	// Даём время токсикам timeout примениться к установленному TCP-соединению.
	// Без этой паузы следующий ProduceRequest может проскочить в окно между
	// cutConnection и реальным применением токсика к сокету, и клиент
	// получит успешный ack вместо ошибки.
	time.Sleep(500 * time.Millisecond)

	ctx2, cancel2 := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel2()
	if err := p.Publish(ctx2, "chaos-src", "evt-during-outage", []byte(`{"seq":1}`)); err == nil {
		t.Fatal("Publish на отрезанной связи вернул nil: fail-closed нарушен")
	}

	// 3) Восстанавливаем: публикация проходит.
	restoreConnection(t, proxy)
	ctx3, cancel3 := context.WithTimeout(context.Background(), testProduceTimeout)
	defer cancel3()
	if err := p.Publish(ctx3, "chaos-src", "evt-after-recovery", []byte(`{"seq":2}`)); err != nil {
		t.Fatalf("Publish после восстановления: %v", err)
	}

	// Итог: ровно 2 события — evt-warm и evt-after-recovery;
	// evt-during-outage в топике быть не должно.
	consumer := newConsumer(t, []string{chaosBroker}, topic)
	records := readRecords(t, consumer, 2)

	wantIDs := map[string]bool{"evt-warm": true, "evt-after-recovery": true}
	for _, r := range records {
		var evID string
		for _, h := range r.Headers {
			if h.Key == HeaderEventID {
				evID = string(h.Value)
			}
		}
		if !wantIDs[evID] {
			t.Fatalf("в топике неожиданное событие %q (ожидали только evt-warm и evt-after-recovery)", evID)
		}
	}
}

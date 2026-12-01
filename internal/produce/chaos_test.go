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
	t.Logf("[chaos] инициализация клиента toxiproxy")

	addr := strings.TrimSpace(os.Getenv(envToxiproxy))
	if addr == "" {
		addr = "http://localhost:8474"
		t.Logf("[chaos] переменная %s не задана, используется дефолт: %s", envToxiproxy, addr)
	} else {
		t.Logf("[chaos] адрес toxiproxy API из env: %s", addr)
	}

	brokersEnv := strings.TrimSpace(os.Getenv(envBrokers))
	if brokersEnv == "" {
		t.Logf("[chaos] ❌ переменная %s не задана — прерываем тест", envBrokers)
		t.Fatalf("%s не задана: запусти ./scripts/chaos/chaos.sh — он поднимет хаос-compose и задаст брокера %s=%s", envBrokers, envBrokers, chaosBroker)
	}
	t.Logf("[chaos] брокер задан: %s", brokersEnv)

	return toxiproxyclient.NewClient(addr)
}

// waitForToxiproxy ждёт готовности API (контейнер мог только что стартовать).
func waitForToxiproxy(t *testing.T, client *toxiproxyclient.Client) {
	t.Helper()
	t.Logf("[chaos] ожидание готовности toxiproxy API (таймаут 30s)")

	deadline := time.Now().Add(30 * time.Second)
	var lastErr error
	attempt := 0
	for time.Now().Before(deadline) {
		attempt++
		if _, err := client.Proxies(); err == nil {
			t.Logf("[chaos] ✅ toxiproxy API ответил на попытке #%d", attempt)
			return
		} else {
			lastErr = err
			t.Logf("[chaos] попытка #%d: toxiproxy API недоступен: %v", attempt, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Logf("[chaos] ❌ toxiproxy API не ответил за 30s после %d попыток", attempt)
	t.Fatalf("toxiproxy API не ответил за 30s: %v", lastErr)
}

// createKafkaProxy поднимает прокси до брокера. Перед созданием убираем
// прокси, оставшийся от упавшего/паниковавшего прогона: t.Cleanup при
// панике по общему таймауту теста не отрабатывает, и повторный запуск
// упирается в HTTP 409 «proxy already exists».
//
// Сам прокси в cleanup НЕ удаляем: небос-интеграционные тесты пакета
// (TestPublishAndConsume и др.) тоже ходят через 19092 и рассчитывают,
// что порт жив. Полный lifecycle окружения принадлежит
// scripts/chaos/chaos.sh (down -v) — за его пределами подчищает
// stale-удаление перед следующим созданием.
func createKafkaProxy(t *testing.T, client *toxiproxyclient.Client) *toxiproxyclient.Proxy {
	t.Helper()
	t.Logf("[chaos] создание Kafka-прокси %s (%s → %s)", chaosProxyName, chaosListen, chaosUpstream)

	if stale, err := client.Proxy(chaosProxyName); err == nil && stale != nil {
		t.Logf("[chaos] 🗑️ обнаружен stale-прокси %s — удаляем перед созданием", chaosProxyName)
		_ = stale.Delete()
	} else {
		t.Logf("[chaos] stale-прокси %s не найден — создаём с нуля", chaosProxyName)
	}

	proxy, err := client.CreateProxy(chaosProxyName, chaosListen, chaosUpstream)
	if err != nil {
		t.Logf("[chaos] ❌ ошибка создания прокси: %v", err)
		t.Fatalf("создание прокси %s (%s → %s): %v", chaosProxyName, chaosListen, chaosUpstream, err)
	}
	t.Logf("[chaos] ✅ прокси %s создан, слушает %s", chaosProxyName, chaosListen)

	// Снимаем все токсики, которые могли остаться после упавшего теста,
	// но сам прокси оставляем: авария одного теста не должна ронять
	// соседние через «повисший» timeout-токсик.
	t.Cleanup(func() {
		t.Logf("[chaos] cleanup: снятие всех токсиков с прокси %s", chaosProxyName)
		toxics, err := proxy.Toxics()
		if err != nil {
			t.Logf("[chaos] ⚠️ не удалось получить список токсиков при cleanup: %v (best-effort)", err)
			return // best-effort: прокси мог умереть вместе с окружением
		}
		for _, toxic := range toxics {
			t.Logf("[chaos] cleanup: удаляем токсик %q", toxic.Name)
			_ = proxy.RemoveToxic(toxic.Name)
		}
	})

	return proxy
}

// cutConnection включает токсики close в ОБА направления:
// upstream (клиент → брокер) и downstream (брокер → клиент).
// Тип токсика "close" немедленно рвёт TCP-соединения (RST), в отличие от
// "timeout", который только блокирует данные на существующем соединении
// и может пропустить Publish через уже установленный сокет.
func cutConnection(t *testing.T, proxy *toxiproxyclient.Proxy) {
	t.Helper()
	t.Logf("[chaos] ✂️ разрыв соединения (токсики close в обоих направлениях)")
	for _, dir := range []string{"upstream", "downstream"} {
		toxicName := "down-" + dir
		t.Logf("[chaos] применяем токсик close: name=%s, direction=%s, toxicity=1.0", toxicName, dir)
		_, err := proxy.AddToxic(toxicName, "close", dir, 1.0, toxiproxyclient.Attributes{})
		if err != nil {
			t.Logf("[chaos] ❌ не удалось применить токсик %s: %v", toxicName, err)
			t.Fatalf("включение токсика down-%s: %v", dir, err)
		}
		t.Logf("[chaos] ✅ токсик %s применён", toxicName)
	}
}

// restoreConnection убирает оба токсика: связь восстанавливается целиком.
func restoreConnection(t *testing.T, proxy *toxiproxyclient.Proxy) {
	t.Helper()
	t.Logf("[chaos] 🔗 восстановление соединения (снятие токсиков close)")
	for _, dir := range []string{"upstream", "downstream"} {
		toxicName := "down-" + dir
		t.Logf("[chaos] снимаем токсик %s", toxicName)
		if err := proxy.RemoveToxic(toxicName); err != nil {
			t.Logf("[chaos] ❌ не удалось снять токсик %s: %v", toxicName, err)
			t.Fatalf("снятие токсика down-%s: %v", dir, err)
		}
		t.Logf("[chaos] ✅ токсик %s снят", toxicName)
	}
}

// TestChaos_Publish_RecoversDuringRetries — сценарий «отказ до публикации,
// восстановление посреди ретраев». Publish стартует в отрезанную сеть,
// связь возвращается посреди ретраев — и та же публикация доезжает до
// брокера (ретраи Policy или внутренние ретраи kgo). Консюмер читает ровно
// одно событие с правильным event_id: нет ни потери, ни дубля.
func TestChaos_Publish_RecoversDuringRetries(t *testing.T) {
	t.Logf("[chaos] === запуск сценария: восстановление посреди ретраев ===")

	client := chaosToxiproxy(t)
	waitForToxiproxy(t, client)

	// Порядок критичен: сначала прокси (порт 19092), только потом
	// обращения к брокеру через него.
	proxy := createKafkaProxy(t, client)

	admin := newKafkaAdmin(t, []string{chaosBroker})
	t.Logf("[chaos] инициализация admin-клиента для брокера %s", chaosBroker)
	waitForBroker(t, admin)
	topic := newTestTopic(t, admin)
	t.Logf("[chaos] тестовый топик создан: %s", topic)

	p, err := NewProducer(testCfg([]string{chaosBroker}, topic))
	if err != nil {
		t.Logf("[chaos] ❌ NewProducer вернул ошибку: %v", err)
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()
	t.Logf("[chaos] ✅ продюсер инициализирован")

	cutConnection(t, proxy)

	// Даём время токсикам примениться: close рвёт соединения немедленно,
	// но нужно убедиться, что клиент заметил разрыв.
	t.Logf("[chaos] пауза 500ms для применения токсиков close")
	time.Sleep(500 * time.Millisecond)

	const src = "chaos-src"
	const evID = "evt-chaos-recover"
	payload := []byte(`{"type":"chaos_probe"}`)
	t.Logf("[chaos] готовим публикацию: src=%s, event_id=%s", src, evID)

	var pubErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		t.Logf("[chaos] Publish запущен в горутине (ctx timeout=90s)")
		pubErr = p.Publish(ctx, src, evID, payload)
		if pubErr != nil {
			t.Logf("[chaos] Publish в горутине завершился с ошибкой: %v", pubErr)
		} else {
			t.Logf("[chaos] Publish в горутине завершился успешно")
		}
	}()

	// Даём Publish войти в ретраи, затем восстанавливаем связь.
	t.Logf("[chaos] пауза 1500ms — даём Publish уйти в ретраи")
	time.Sleep(1500 * time.Millisecond)
	t.Logf("[chaos] восстанавливаем соединение посреди ретраев")
	restoreConnection(t, proxy)
	t.Logf("[chaos] ожидаем завершения горутины Publish")
	<-done
	t.Logf("[chaos] горутина Publish завершилась")

	if pubErr != nil {
		t.Logf("[chaos] ❌ Publish не восстановился после снятия отказа")
		t.Fatalf("Publish не восстановился после снятия отказа: %v", pubErr)
	}
	t.Logf("[chaos] ✅ Publish успешно восстановился")

	t.Logf("[chaos] запуск консюмера для чтения 1 события из топика %s", topic)
	consumer := newConsumer(t, []string{chaosBroker}, topic)
	records := readRecords(t, consumer, 1)
	t.Logf("[chaos] прочитано записей: %d", len(records))
	assertRecord(t, records[0], src, evID, payload)
	t.Logf("[chaos] ✅ запись валидна, сценарий пройден")
}

// TestChaos_Publish_EstablishedConnectionBreak — сценарий «обрыв на живом
// соединении». Прогреваем продюсер успешной записью, рвём связь, убеждаемся:
// Publish fail-closed (ошибка за ограниченное время, зависаний нет),
// восстанавливаем — следующая публикация доезжает. В топике ровно два
// события: до и после аварии.
func TestChaos_Publish_EstablishedConnectionBreak(t *testing.T) {
	t.Logf("[chaos] === запуск сценария: обрыв на установленном соединении ===")

	client := chaosToxiproxy(t)
	waitForToxiproxy(t, client)

	// Порядок критичен: сначала прокси (порт 19092), только потом
	// обращения к брокеру через него.
	proxy := createKafkaProxy(t, client)

	admin := newKafkaAdmin(t, []string{chaosBroker})
	t.Logf("[chaos] инициализация admin-клиента для брокера %s", chaosBroker)
	waitForBroker(t, admin)
	topic := newTestTopic(t, admin)
	t.Logf("[chaos] тестовый топик создан: %s", topic)

	p, err := NewProducer(testCfg([]string{chaosBroker}, topic))
	if err != nil {
		t.Logf("[chaos] ❌ NewProducer вернул ошибку: %v", err)
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()
	t.Logf("[chaos] ✅ продюсер инициализирован")

	// 1) Прогрев. Прокси добавляет латентность, и свежесозданный топик
	// пару мгновений не попадает в метаданные брокера, который принимает
	// запись (UNKNOWN_TOPIC_OR_PARTITION) — гонка метаданных, а не баг
	// продюсера, поэтому прогрев повторяем короткими попытками.
	t.Logf("[chaos] [этап 1/3] прогрев продюсера (до 20 попыток)")
	var warmErr error
	for i := 0; i < 20; i++ {
		t.Logf("[chaos] прогрев: попытка #%d/20", i+1)
		ctxW, cancelW := context.WithTimeout(context.Background(), testProduceTimeout)
		warmErr = p.Publish(ctxW, "chaos-src", "evt-warm", []byte(`{"seq":0}`))
		cancelW()
		if warmErr == nil {
			t.Logf("[chaos] ✅ прогревочная Publish успешна на попытке #%d", i+1)
			break
		}
		if !strings.Contains(warmErr.Error(), "UNKNOWN_TOPIC_OR_PARTITION") {
			t.Logf("[chaos] ⚠️ прогрев: ошибка не UNKNOWN_TOPIC_OR_PARTITION — %v, прерываем прогрев", warmErr)
			break // другая ошибка — падаем честно, гонка тут ни при чём
		}
		t.Logf("[chaos] прогрев: UNKNOWN_TOPIC_OR_PARTITION — ждём 250ms")
		time.Sleep(250 * time.Millisecond)
	}
	if warmErr != nil {
		t.Logf("[chaos] ❌ прогрев провалился: %v", warmErr)
		t.Fatalf("прогревочная Publish: %v", warmErr)
	}

	// 2) Рвём связь: Publish обязан вернуть ошибку за ограниченное время
	// (fail-closed, без зависания).
	t.Logf("[chaos] [этап 2/3] разрыв установленного соединения")
	cutConnection(t, proxy)

	// Даём время токсикам close разорвать установленные TCP-соединения.
	// Без этой паузы следующий Publish может проскочить через буфер
	// клиента до того, как клиент заметит разрыв.
	t.Logf("[chaos] пауза 500ms для применения разрыва")
	time.Sleep(500 * time.Millisecond)

	t.Logf("[chaos] Publish на отрезанной связи — ожидаем fail-closed ошибку")
	ctx2, cancel2 := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel2()
	if err := p.Publish(ctx2, "chaos-src", "evt-during-outage", []byte(`{"seq":1}`)); err == nil {
		t.Logf("[chaos] ❌ Publish вернул nil на отрезанной связи — fail-closed нарушен")
		t.Fatal("Publish на отрезанной связи вернул nil: fail-closed нарушен")
	} else {
		t.Logf("[chaos] ✅ Publish честно вернул ошибку (fail-closed): %v", err)
	}

	// 3) Восстанавливаем: публикация проходит.
	t.Logf("[chaos] [этап 3/3] восстановление соединения и финальная публикация")
	restoreConnection(t, proxy)
	ctx3, cancel3 := context.WithTimeout(context.Background(), testProduceTimeout)
	defer cancel3()
	if err := p.Publish(ctx3, "chaos-src", "evt-after-recovery", []byte(`{"seq":2}`)); err != nil {
		t.Logf("[chaos] ❌ Publish после восстановления вернул ошибку: %v", err)
		t.Fatalf("Publish после восстановления: %v", err)
	}
	t.Logf("[chaos] ✅ публикация после восстановления прошла успешно")

	// Итог: ровно 2 события — evt-warm и evt-after-recovery;
	// evt-during-outage в топике быть не должно.
	t.Logf("[chaos] чтение событий из топика — ожидаем ровно 2 записи: evt-warm и evt-after-recovery")
	consumer := newConsumer(t, []string{chaosBroker}, topic)
	records := readRecords(t, consumer, 2)
	t.Logf("[chaos] прочитано записей: %d", len(records))

	wantIDs := map[string]bool{"evt-warm": true, "evt-after-recovery": true}
	for i, r := range records {
		var evID string
		for _, h := range r.Headers {
			if h.Key == HeaderEventID {
				evID = string(h.Value)
			}
		}
		t.Logf("[chaos] запись #%d: event_id=%s", i+1, evID)
		if !wantIDs[evID] {
			t.Logf("[chaos] ❌ в топике неожиданное событие %q", evID)
			t.Fatalf("в топике неожиданное событие %q (ожидали только evt-warm и evt-after-recovery)", evID)
		}
	}
	t.Logf("[chaos] ✅ все прочитанные события ожидаемы — сценарий пройден")
}

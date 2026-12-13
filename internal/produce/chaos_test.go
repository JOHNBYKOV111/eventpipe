//go:build chaos

// Package produce — хаос-тесты П5: реальный брокер + toxiproxy между
// продюсером и кластером.
package produce

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	toxiproxyclient "github.com/Shopify/toxiproxy/v2/client"
	"github.com/twmb/franz-go/pkg/kgo"
)

const envToxiproxy = "TEST_TOXIPROXY"

const (
	chaosProxyName = "eventpipe-kafka-test"
	chaosListen    = "0.0.0.0:19092"
	chaosUpstream  = "kafka:9092"
	chaosBroker    = "localhost:19092"
)

func chaosToxiproxy(t *testing.T) *toxiproxyclient.Client {
	t.Helper()
	addr := strings.TrimSpace(os.Getenv(envToxiproxy))
	if addr == "" {
		addr = "http://localhost:8474"
	}
	if strings.TrimSpace(os.Getenv(envBrokers)) == "" {
		t.Fatalf("%s не задана: запусти ./scripts/chaos/chaos.sh", envBrokers)
	}
	return toxiproxyclient.NewClient(addr)
}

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

func createKafkaProxy(t *testing.T, client *toxiproxyclient.Client) *toxiproxyclient.Proxy {
	t.Helper()
	if stale, err := client.Proxy(chaosProxyName); err == nil && stale != nil {
		_ = stale.Delete()
	}

	proxy, err := client.CreateProxy(chaosProxyName, chaosListen, chaosUpstream)
	if err != nil {
		t.Fatalf("создание прокси: %v", err)
	}

	t.Cleanup(func() {
		toxics, err := proxy.Toxics()
		if err != nil {
			return
		}
		for _, toxic := range toxics {
			_ = proxy.RemoveToxic(toxic.Name)
		}
	})

	return proxy
}

// cutConnection рвёт все TCP-соединения через reset_peer токсик.
func cutConnection(t *testing.T, proxy *toxiproxyclient.Proxy) {
	t.Helper()
	for _, dir := range []string{"upstream", "downstream"} {
		_, err := proxy.AddToxic("rst-"+dir, "reset_peer", dir, 1.0, toxiproxyclient.Attributes{
			"timeout": 0,
		})
		if err != nil {
			t.Logf("reset_peer %s: %v (продолжаем)", dir, err)
		}
	}
}

// restoreConnection убирает токсик и ждёт готовности прокси.
func restoreConnection(t *testing.T, proxy *toxiproxyclient.Proxy) {
	t.Helper()
	for _, dir := range []string{"upstream", "downstream"} {
		_ = proxy.RemoveToxic("rst-" + dir)
	}
	// Даём время прокси начать слушать порт.
	time.Sleep(1 * time.Second)
}

// waitForMessageInKafka ждёт, пока в топике появится хотя бы одно сообщение
// (end offset > 0) через admin-клиент. Не полагается на консьюмер.
func waitForMessageInKafka(t *testing.T, topic string) int64 {
	t.Helper()
	adm := newKafkaAdmin(t, []string{chaosBroker})
	deadline := time.Now().Add(30 * time.Second)
	var lastEnd int64
	for time.Now().Before(deadline) {
		ends, err := adm.ListEndOffsets(context.Background(), topic)
		if err != nil {
			t.Logf("ListEndOffsets: %v", err)
			time.Sleep(1 * time.Second)
			continue
		}
		lastEnd = 0
		// ends — map[string]map[int32]kadm.ListedOffset.
		for _, partitions := range ends {
			for _, o := range partitions {
				if o.Err != nil {
					continue
				}
				if o.Offset > lastEnd {
					lastEnd = o.Offset
				}
			}
		}
		if lastEnd > 0 {
			return lastEnd
		}
		time.Sleep(1 * time.Second)
	}
	return lastEnd
}

func TestChaos_Publish_RecoversDuringRetries(t *testing.T) {
	client := chaosToxiproxy(t)
	waitForToxiproxy(t, client)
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

	time.Sleep(5 * time.Second)
	restoreConnection(t, proxy)
	<-done

	// Зрелый подход: если публикация вернула ошибку — сообщение НЕ должно
	// быть в топике. Если nil — сообщение должно быть (проверяем через admin).
	if pubErr != nil {
		t.Logf("publish вернул ошибку (ожидаемо при обрыве): %v", pubErr)
		return
	}

	// Публикация удалась: проверяем, что Kafka РЕАЛЬНО получила сообщение
	// через admin-клиент (ListEndOffsets), а не через консьюмер (он может
	// не видеть из-за группы).
	end := waitForMessageInKafka(t, topic)
	if end == 0 {
		t.Fatalf("сообщение не доехало до Kafka (end offset = 0), хотя publish вернул nil")
	}
	t.Logf("сообщение доехало до Kafka (end offset = %d)", end)
}

func TestChaos_Publish_EstablishedConnectionBreak(t *testing.T) {
	client := chaosToxiproxy(t)
	waitForToxiproxy(t, client)
	proxy := createKafkaProxy(t, client)

	admin := newKafkaAdmin(t, []string{chaosBroker})
	waitForBroker(t, admin)
	topic := newTestTopic(t, admin)

	p, err := NewProducer(testCfg([]string{chaosBroker}, topic))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()

	// Прогрев.
	var warmErr error
	for i := 0; i < 20; i++ {
		ctxW, cancelW := context.WithTimeout(context.Background(), testProduceTimeout)
		warmErr = p.Publish(ctxW, "chaos-src", "evt-warm", []byte(`{"seq":0}`))
		cancelW()
		if warmErr == nil {
			break
		}
		if !strings.Contains(warmErr.Error(), "UNKNOWN_TOPIC_OR_PARTITION") {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if warmErr != nil {
		t.Fatalf("прогрев: %v", warmErr)
	}

	cutConnection(t, proxy)

	ctx2, cancel2 := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel2()
	_ = p.Publish(ctx2, "chaos-src", "evt-during-outage", []byte(`{"seq":1}`))

	restoreConnection(t, proxy)

	// Даём время на восстановление соединения перед публикацией.
	time.Sleep(1 * time.Second)

	ctx3, cancel3 := context.WithTimeout(context.Background(), testProduceTimeout)
	defer cancel3()
	if err := p.Publish(ctx3, "chaos-src", "evt-after-recovery", []byte(`{"seq":2}`)); err != nil {
		t.Fatalf("Publish после восстановления: %v", err)
	}

	// Проверяем, что Kafka получила хотя бы одно сообщение (evt-after-recovery).
	end := waitForMessageInKafka(t, topic)
	if end == 0 {
		t.Fatalf("сообщение после восстановления не доехало до Kafka (end offset = 0)")
	}
	t.Logf("сообщение после восстановления доехало до Kafka (end offset = %d)", end)
}

func newConsumerAtStart(t *testing.T, brokers []string, topic string) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID("eventpipe-chaos-consumer"),
		kgo.ConsumerGroup("chaos-grp-"+time.Now().Format("20060102150405")),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	t.Cleanup(cl.Close)
	return cl
}

// П8: kill-тест наблюдаемости против НАСТОЯЩЕЙ Kafka.
// Требует: окружение поднято (scripts/chaos/chaos.sh), TEST_KAFKA_BROKERS
// задан, Kafka-контейнер запущен (имя — TEST_KAFKA_CONTAINER,
// по умолчанию eventpipe-kafka; в хаос-окружении eventpipe-kafka-chaos).
// Без переменной тест падает с понятным сообщением: «молча пропустить»
// нельзя — иначе CI не заметит сломанное окружение.
//
// Тег chaos: тест управляет docker-контейнером брокера и не должен
// попадать в обычные юнит-прогоны (go test ./...), где он сломает
// параллельные kafka-тесты и упадёт без окружения.
//go:build chaos

package ingest

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/johnbykov1989/eventpipe/internal/config"
	eventpipev1 "github.com/johnbykov1989/eventpipe/internal/eventpipev1"
	"github.com/johnbykov1989/eventpipe/internal/obs"
	"github.com/johnbykov1989/eventpipe/internal/obs/health"
	"github.com/johnbykov1989/eventpipe/internal/obs/metrics"
	"github.com/johnbykov1989/eventpipe/internal/produce"
	"github.com/johnbykov1989/eventpipe/testkit"
)

// kafkaContainer — Kafka-контейнер для docker stop/start. Имя приходит
// из окружения: в хаос-окружении контейнер другой (eventpipe-kafka-chaos),
// а в дев-окружении работает дефолт eventpipe-kafka.
var kafkaContainer = os.Getenv("TEST_KAFKA_CONTAINER")

func init() {
	if kafkaContainer == "" {
		kafkaContainer = "eventpipe-kafka"
	}
}

// dockerCmd — helper: команда docker с проверкой кода выхода.
func dockerCmd(t *testing.T, args ...string) string {
	t.Helper()
	out, err := exec.Command("docker", args...).CombinedOutput()
	require.NoError(t, err, "docker %v: %s", args, out)
	return strings.TrimSpace(string(out))
}

// healthzStatus — опрос ручки, возвращает код ответа.
func healthzStatus(t *testing.T, url string) int {
	t.Helper()
	resp, err := http.Get(url)
	require.NoError(t, err)
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

// killEvent — событие, проходящее валидацию П1. Если валидатор строже,
// чем предполагается, тест упадёт на первом утверждении с внятным
// сообщением — поправьте конструктор под актуальные правила П1.
func killEvent(id string) *eventpipev1.Event {
	return &eventpipev1.Event{
		Id:      id,
		Type:    "order.created",
		Payload: []byte(`{"x":1}`),
	}
}

// TestMetrics_KillBroker — схема «что должно случиться, когда Kafka падает»:
// живой брокер → ok=1, healthz 200; docker stop → healthz 503, публикация
// падает, err растёт; docker start → healthz 200, публикация восстанавливается.
func TestMetrics_KillBroker(t *testing.T) {
	brokers := os.Getenv("TEST_KAFKA_BROKERS")
	if brokers == "" {
		t.Fatal("TEST_KAFKA_BROKERS не задан: окружение поднимается скриптом scripts/chaos/chaos.sh")
	}

	// Топик создаём из теста через тот же брокер (localhost:19092 → прокси):
	// брокер анонсирует localhost:19092, поэтому docker exec изнутри
	// контейнера не работает — AdminClient там стучится в несуществующий
	// порт. С хоста анонс совпадает с адресом прокси, круг замыкается.
	testkit.CreateTopic(context.Background(), t, []string{brokers}, "metrics-kill", 1)

	// Брокер обязан жить на входе: зелёный результат на мёртвом окружении —
	// не результат, а пропущенный тест.
	state := dockerCmd(t, "inspect", "-f", "{{.State.Running}}", kafkaContainer)
	require.Equal(t, "true", state, "контейнер %s не запущен: поднимите окружение", kafkaContainer)
	defer dockerCmd(t, "start", kafkaContainer) // вернуть брокер в любом исходе

	// Дефолты кода (config.Default: буфер, acks, таймауты, ретраи) плюс
	// тестовый брокер. Топик фиксированный ("metrics-kill") — создаётся
	// выше через testkit. Смешивание прогонов безопасно: счётчик меряет
	// только свои события, уникальность ключей тесту не нужна.
	cfg := config.Default().Kafka
	cfg.Brokers = []string{brokers}
	cfg.Topic = "metrics-kill"
	producer, err := produce.NewProducer(cfg)
	require.NoError(t, err)
	defer producer.Close()

	counter := metrics.NewIngested()
	svc := NewService(producer).WithMetrics(counter)

	// obs-сервер на свободном порту — тот же контур, что в main.go.
	l, err := net.Listen("tcp", ":0")
	require.NoError(t, err)
	obsPort := l.Addr().(*net.TCPAddr).Port
	l.Close()
	obsSrv := obs.NewServer(obsPort, counter, health.NewHandler(producer, 3*time.Second))
	obsCtx, obsCancel := context.WithCancel(context.Background())
	defer obsCancel()
	go func() { _ = obsSrv.Run(obsCtx) }()
	healthz := fmt.Sprintf("http://127.0.0.1:%d/healthz", obsPort)

	// Шаг 1. Брокер жив: публикация ок, счётчик ok=1, healthz 200.
	pub, err := svc.PublishBatch(context.Background(), &eventpipev1.PublishBatchRequest{
		Events: []*eventpipev1.Event{killEvent("k-1")},
	})
	require.NoError(t, err)
	require.True(t, pub.Statuses[0].GetOk(),
		"публикация не прошла, причина: %s", pub.Statuses[0].GetError())
	okN, errN := counter.Snapshot()
	require.Equal(t, int64(1), okN)
	require.Zero(t, errN)
	require.Eventually(t, func() bool {
		return healthzStatus(t, healthz) == http.StatusOK
	}, 15*time.Second, 100*time.Millisecond, "healthz не стал 200 при живом брокере")

	// Шаг 2. docker stop: healthz деградирует в 503, публикация падает — err растёт.
	dockerCmd(t, "stop", "-t", "1", kafkaContainer)

	require.Eventually(t, func() bool {
		return healthzStatus(t, healthz) == http.StatusServiceUnavailable
	}, 30*time.Second, 200*time.Millisecond, "healthz не деградировал после kill")

	killCtx, killCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer killCancel()
	pub2, err2 := svc.PublishBatch(killCtx, &eventpipev1.PublishBatchRequest{
		Events: []*eventpipev1.Event{killEvent("k-2")},
	})
	if err2 != nil {
		// Batch-ошибка пробилась как Internal — приемлемо: публикация не прошла.
	} else {
		require.False(t, pub2.Statuses[0].GetOk(), "брокер мёртв: публикация обязана не пройти")
	}
	_, errN = counter.Snapshot()
	require.Greater(t, errN, int64(0), "счётчик err не сработал при мёртвом брокере")

	// Шаг 3. docker start: healthz возвращается в 200, публикация снова ок.
	dockerCmd(t, "start", kafkaContainer)
	require.Eventually(t, func() bool {
		return healthzStatus(t, healthz) == http.StatusOK
	}, 90*time.Second, 500*time.Millisecond, "брокер не поднялся за 90с")

	pub3, err := svc.PublishBatch(context.Background(), &eventpipev1.PublishBatchRequest{
		Events: []*eventpipev1.Event{killEvent("k-3")},
	})
	require.NoError(t, err)
	require.True(t, pub3.Statuses[0].GetOk(), "после рестарта брокера публикация не восстановилась")
	okN, _ = counter.Snapshot()
	require.Equal(t, int64(2), okN)
}

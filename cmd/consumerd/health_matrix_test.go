// П26: health-матрица зависимостей — реальный kill-тест против реальных
// процессов ingestd и consumerd (правила 1/3/4/6): их Kafka-адреса — через
// рвущийся туннель toxiproxy (testkit.Toxi, класс П4/П18), Redis
// consumerd — через testkit.RedisProxy (П17). Матрица:
//   kill Redis → consumerd /healthz 503 (redis: degraded), ingestd 200;
//   reopen Redis → consumerd снова 200 (обратный переход);
//   cut Kafka-туннель → оба /healthz 503 (kafka: degraded);
//   restore → оба снова 200.
// Деградация Redis не останавливает обработку (fail-open П17) — матрица
// фиксирует состояние зависимости, а не боевой путь.

package main_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/johnbykov1989/eventpipe/testkit"
)

// healthOne — один опрос /healthz: код и разобранный JSON. Ошибка до
// готовности сервера — не фатальна (вызывающий повторяет с дедлайном).
func healthOne(t *testing.T, port int) (int, map[string]any) {
	t.Helper()
	resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/healthz", port)) //nolint:gosec,noctx // тестовый GET к локальному серверу
	if err != nil {
		return 0, nil
	}
	defer resp.Body.Close()
	body, rerr := io.ReadAll(resp.Body)
	if rerr != nil {
		return 0, nil
	}
	var parsed map[string]any
	if jerr := json.Unmarshal(body, &parsed); jerr != nil {
		return 0, nil
	}
	return resp.StatusCode, parsed
}

// eventuallyHealth — переход health-ручки в ожидаемое состояние с дедлайном
// (правило 6): wantStatus "ok" (код 200) или "degraded" (код 503) у
// указанной зависимости матрицы.
func eventuallyHealth(t *testing.T, name string, port int, wantStatus, dep string) {
	t.Helper()
	wantCode := http.StatusOK
	if wantStatus == "degraded" {
		wantCode = http.StatusServiceUnavailable
	}
	start := time.Now()
	for {
		code, body := healthOne(t, port)
		if code == wantCode {
			checks, _ := body["checks"].(map[string]any)
			depMap, _ := checks[dep].(map[string]any)
			depStatus, _ := depMap["status"].(string)
			if depStatus == wantStatus {
				return
			}
		}
		if time.Since(start) >= 15*time.Second {
			t.Fatalf("%s: /healthz не стал %s (dep %s) за %v: код=%d тело=%v",
				name, wantStatus, dep, time.Since(start), code, body)
		}
		time.Sleep(pollStep)
	}
}

// startIngestdProcess — запуск реального процесса ingestd (аналог
// startProcess для consumerd, но с pkg cmd/ingestd): тот же приём
// os.Pipe + captureLog, чтобы диагностика отказа была по факту.
func startIngestdProcess(t *testing.T, env []string) (*exec.Cmd, *os.File) {
	t.Helper()
	bin := buildBinary(t, "cmd/ingestd")
	cmd := exec.Command(bin) //nolint:gosec // запуск только что собранного бинарника
	cmd.Env = append(os.Environ(), env...)
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	cmd.Stdout = pw
	cmd.Stderr = pw
	if err := cmd.Start(); err != nil {
		t.Fatalf("start ingestd: %v", err)
	}
	captureLog(pr)
	return cmd, pw
}

// TestHealthMatrix_KillDependencies — реальная матрица: kill зависимостей
// и переходы health-рутин обоих сервисов в обе стороны.
func TestHealthMatrix_KillDependencies(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	bs := brokersFor(t)
	run := time.Now().UnixNano()
	topic := fmt.Sprintf("events-health-mx-%d", run)
	group := fmt.Sprintf("g-health-mx-%d", run)
	tox := testkit.NewToxi(t)
	kafkaProxy := tox.FixedKafkaProxy(t, 19092, "kafka:9092")
	kafkaAddr := "127.0.0.1:19092"

	testkit.CreateTopic(ctx, t, bs, topic, 1)
	pg := testkit.NewPostgres(ctx, t)
	redisProxy := testkit.StartRedisProxy(t, testkit.RedisAddr(t))

	// consumerd: kafka через рвущийся туннель, redis — через туннель П17.
	consumerdPort := freeMetricsPort(t)
	envConsumerd := []string{
		"EVENTPIPE_KAFKA_BROKERS=" + kafkaAddr,
		"EVENTPIPE_KAFKA_TOPIC=" + topic,
		"EVENTPIPE_KAFKA_GROUP_ID=" + group,
		"EVENTPIPE_POSTGRES_DSN=" + pg.MigrateDSN,
		"EVENTPIPE_POSTGRES_MIGRATE_DSN=" + pg.MigrateDSN,
		"EVENTPIPE_REDIS_ADDR=" + redisProxy.Addr(),
		fmt.Sprintf("EVENTPIPE_METRICS_PORT=%d", consumerdPort),
	}
	cmdConsumerd, pwConsumerd, plConsumerd := startProcess(t, envConsumerd)
	t.Cleanup(func() {
		_ = cmdConsumerd.Process.Kill()
		_, _ = cmdConsumerd.Process.Wait()
		_ = pwConsumerd.Close()
	})
	plConsumerd.waitStarted(t)

	// ingestd: kafka через тот же туннель; Redis у него нет — матрица
	// только из kafka. gRPC-порт изолированный (правило 3: дев-сервис
	// на 50051 не трогаем); dev-ключ обязателен (fail-fast П3).
	grpcPort := freeMetricsPort(t)
	ingestMetricsPort := freeMetricsPort(t)
	envIngestd := []string{
		"EVENTPIPE_KAFKA_BROKERS=" + kafkaAddr,
		"EVENTPIPE_KAFKA_TOPIC=" + topic,
		"EVENTPIPE_AUTH_DEV_KEY=epk-dev-test",
		fmt.Sprintf("EVENTPIPE_GRPC_PORT=%d", grpcPort),
		fmt.Sprintf("EVENTPIPE_METRICS_PORT=%d", ingestMetricsPort),
	}
	cmdIngestd, pwIngestd := startIngestdProcess(t, envIngestd)
	t.Cleanup(func() {
		_ = cmdIngestd.Process.Kill()
		_, _ = cmdIngestd.Process.Wait()
		_ = pwIngestd.Close()
	})

	// Базовая линия: оба сервиса живы, зависимости живы.
	eventuallyHealth(t, "consumerd baseline", consumerdPort, "ok", "kafka")
	eventuallyHealth(t, "consumerd baseline redis", consumerdPort, "ok", "redis")
	eventuallyHealth(t, "ingestd baseline", ingestMetricsPort, "ok", "kafka")

	// Кейс 1: kill Redis → consumerd деградирован, ingestd ок.
	redisProxy.Kill()
	eventuallyHealth(t, "consumerd после kill Redis", consumerdPort, "degraded", "redis")
	eventuallyHealth(t, "ingestd после kill Redis", ingestMetricsPort, "ok", "kafka")

	// Обратный переход: Redis вернулся — consumerd снова ok.
	redisProxy.Reopen()
	eventuallyHealth(t, "consumerd после reopen Redis", consumerdPort, "ok", "redis")

	// Кейс 2: kill Kafka (реальный разрыв туннеля) → оба деградированы.
	tox.CutHard(t, kafkaProxy)
	eventuallyHealth(t, "consumerd после cut Kafka", consumerdPort, "degraded", "kafka")
	eventuallyHealth(t, "ingestd после cut Kafka", ingestMetricsPort, "degraded", "kafka")

	// Обратный переход: брокер вернулся — оба снова ok.
	tox.RestoreHard(t, kafkaProxy)
	eventuallyHealth(t, "consumerd после restore Kafka", consumerdPort, "ok", "kafka")
	eventuallyHealth(t, "ingestd после restore Kafka", ingestMetricsPort, "ok", "kafka")

	// Процессы пережили всю матрицу: health — отражение зависимостей,
	// а не смерть сервиса.
	processAlive(t, cmdConsumerd)
	processAlive(t, cmdIngestd)
}

// Тесты пакета config — real-only (AGENTS.md, правило 2): реальные файлы,
// реальное окружение, реальный парсер YAML. Чистая логика — юнит-тестами
// против реального кода; моков здесь нет и быть не может.
//
// ВАЖНО: тесты с t.Setenv нельзя помечать t.Parallel() — t.Setenv
// паникует в параллельных тестах (окружение процесса общее).
package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// writeTemp создаёт временный YAML-файл и возвращает путь к нему.
func writeTemp(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("запись временного конфига: %v", err)
	}
	return path
}

// TestLoadDefaults фиксирует контракт дефолтов. Порты 50051/9090 и
// 6 партиций из П0 меняются только вместе с архитектурой (П0/П7).
func TestLoadDefaults(t *testing.T) {
	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load(\"\"): неожиданная ошибка: %v", err)
	}

	want := Default()
	if !reflect.DeepEqual(cfg, want) {
		t.Fatalf("Load(\"\") ≠ Default():\n got: %#v\nwant: %#v", cfg, want)
	}

	// Явные проверки ключевых констант — чтобы при случайной правке
	// дефолта сообщение было читаемым, а не «двумя структурами».
	if cfg.GRPCPort != 50051 {
		t.Errorf("grpc_port = %d, хочу 50051 (П0)", cfg.GRPCPort)
	}
	if cfg.MetricsPort != 9090 {
		t.Errorf("metrics_port = %d, хочу 9090 (П0)", cfg.MetricsPort)
	}
	if cfg.Kafka.Partitions != 6 {
		t.Errorf("kafka.partitions = %d, хочу 6 (П0/П7)", cfg.Kafka.Partitions)
	}
	if cfg.DLQ.Topic != "events.dlq" {
		t.Errorf("dlq.topic = %q, хочу %q", cfg.DLQ.Topic, "events.dlq")
	}
	if time.Duration(cfg.Redis.DedupTTL) != 5*time.Minute {
		t.Errorf("dedup_ttl = %v, хочу 5m", cfg.Redis.DedupTTL)
	}
}

// TestExampleYAMLMatchesDefaults — главный тест согласованности П0:
// configs/config.example.yaml обязан разворачиваться ровно в Default().
// Если кто-то поменяет число в YAML или в коде — тест упадёт первым.
func TestExampleYAMLMatchesDefaults(t *testing.T) {
	// Путь от internal/config к корню репозитория: cwd теста — каталог пакета.
	path := filepath.Join("..", "..", "configs", "config.example.yaml")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load(%s): %v", path, err)
	}

	want := Default()
	if !reflect.DeepEqual(cfg, want) {
		t.Fatalf("config.example.yaml разошёлся с дефолтами кода:\n got: %#v\nwant: %#v", cfg, want)
	}
}

// TestEnvOverridesYAML — DoD П0 (б): env перекрывает YAML, а ключи без
// env остаются из YAML. Никаких заглушек: реальный файл + реальный env.
func TestEnvOverridesYAML(t *testing.T) {
	path := writeTemp(t, `
grpc_port: 60001
kafka:
  brokers:
    - "kafka-test:9092"
  partitions: 8
`)
	t.Setenv("EVENTPIPE_GRPC_PORT", "50052")
	t.Setenv("EVENTPIPE_KAFKA_PARTITIONS", "12")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.GRPCPort != 50052 {
		t.Errorf("grpc_port = %d, хочу 50052 (env перекрыл YAML)", cfg.GRPCPort)
	}
	if cfg.Kafka.Partitions != 12 {
		t.Errorf("kafka.partitions = %d, хочу 12 (env перекрыл YAML)", cfg.Kafka.Partitions)
	}
	if len(cfg.Kafka.Brokers) != 1 || cfg.Kafka.Brokers[0] != "kafka-test:9092" {
		t.Errorf("kafka.brokers = %v, хочу [kafka-test:9092] (YAML без env не тронут)", cfg.Kafka.Brokers)
	}
	if cfg.MetricsPort != 9090 {
		t.Errorf("metrics_port = %d, хочу 9090 (дефолт не тронут)", cfg.MetricsPort)
	}
}

// TestEnvWithoutFile — env работает и без YAML-файла.
func TestEnvWithoutFile(t *testing.T) {
	t.Setenv("EVENTPIPE_METRICS_PORT", "9091")

	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.MetricsPort != 9091 {
		t.Errorf("metrics_port = %d, хочу 9091", cfg.MetricsPort)
	}
	if cfg.GRPCPort != 50051 {
		t.Errorf("grpc_port = %d, хочу 50051 (дефолт)", cfg.GRPCPort)
	}
}

// TestBrokersFromEnvCommaSeparated — срез парсится из env через запятую,
// с пробелами и без.
func TestBrokersFromEnvCommaSeparated(t *testing.T) {
	t.Setenv("EVENTPIPE_KAFKA_BROKERS", "b1:9092, b2:9092 ,b3:9092")

	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := []string{"b1:9092", "b2:9092", "b3:9092"}
	if !reflect.DeepEqual(cfg.Kafka.Brokers, want) {
		t.Errorf("brokers = %v, хочу %v", cfg.Kafka.Brokers, want)
	}
}

// TestDurationFromEnv — Duration-поля читаются из env.
func TestDurationFromEnv(t *testing.T) {
	t.Setenv("EVENTPIPE_REDIS_DEDUP_TTL", "90s")
	t.Setenv("EVENTPIPE_RETRY_INITIAL_BACKOFF", "250ms")

	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if time.Duration(cfg.Redis.DedupTTL) != 90*time.Second {
		t.Errorf("dedup_ttl = %v, хочу 90s", cfg.Redis.DedupTTL)
	}
	if time.Duration(cfg.Retry.InitialBackoff) != 250*time.Millisecond {
		t.Errorf("initial_backoff = %v, хочу 250ms", cfg.Retry.InitialBackoff)
	}
}

// TestLoadErrors — ошибки загрузки детектируются на старте.
func TestLoadErrors(t *testing.T) {
	tests := []struct {
		name    string
		path    string
		wantSub string
	}{
		{
			name:    "файл указан, но отсутствует",
			path:    filepath.Join(t.TempDir(), "нет_такого.yaml"),
			wantSub: "no such file",
		},
		{
			name:    "сломанный YAML",
			path:    writeTemp(t, "grpc_port: [это не число"),
			wantSub: "parse",
		},
		{
			name:    "недопустимое значение в YAML",
			path:    writeTemp(t, "grpc_port: 70000"),
			wantSub: "grpc_port",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Load(tt.path)
			if err == nil {
				t.Fatalf("Load(%s): ожидалась ошибка, получили nil", tt.path)
			}
			if !strings.Contains(err.Error(), tt.wantSub) {
				t.Errorf("ошибка %q не содержит %q", err.Error(), tt.wantSub)
			}
		})
	}
}

// TestValidateAggregatesErrors — Validate возвращает все проблемы сразу,
// а не первую (диагностика конфига за один прогон).
func TestValidateAggregatesErrors(t *testing.T) {
	cfg := Default()
	cfg.GRPCPort = 0
	cfg.MetricsPort = cfg.GRPCPort // совпадение портов
	cfg.Kafka.Partitions = -1
	cfg.DLQ.Topic = ""

	err := cfg.Validate()
	if err == nil {
		t.Fatal("ожидалась ошибка, получили nil")
	}
	for _, want := range []string{"grpc_port", "metrics_port", "partitions", "dlq.topic"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("ошибка валидации не упомянула %q:\n%s", want, err.Error())
		}
	}
}

// TestValidConfigPasses — контрольная: дефолтный конфиг валиден.
func TestValidConfigPasses(t *testing.T) {
	if err := Default().Validate(); err != nil {
		t.Fatalf("дефолтный конфиг не должен падать в Validate: %v", err)
	}
}

// TestProducerRetryDefaults фиксирует дефолты ретрай-политики продюсера (П5):
// значения обязаны совпадать с тем, что ждёт internal/produce.
func TestProducerRetryDefaults(t *testing.T) {
	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load(\"\"): %v", err)
	}

	if cfg.Kafka.Producer.Retry.Attempts != 5 {
		t.Errorf("attempts = %d, хочу 5", cfg.Kafka.Producer.Retry.Attempts)
	}
	if time.Duration(cfg.Kafka.Producer.Retry.InitialBackoff) != 200*time.Millisecond {
		t.Errorf("initial_backoff = %v, хочу 200ms", cfg.Kafka.Producer.Retry.InitialBackoff)
	}
	if time.Duration(cfg.Kafka.Producer.Retry.MaxBackoff) != 5*time.Second {
		t.Errorf("max_backoff = %v, хочу 5s", cfg.Kafka.Producer.Retry.MaxBackoff)
	}
	if cfg.Kafka.Producer.Retry.Jitter != 0.3 {
		t.Errorf("jitter = %v, хочу 0.3", cfg.Kafka.Producer.Retry.Jitter)
	}
	if time.Duration(cfg.Kafka.Producer.PublishTimeout) != 10*time.Second {
		t.Errorf("publish_timeout = %v, хочу 10s", cfg.Kafka.Producer.PublishTimeout)
	}
}

// TestProducerRetryFromEnv — env-разбор вложенной секции producer.retry,
// включая float64-джиттер и Duration-поля. t.Setenv — без t.Parallel().
func TestProducerRetryFromEnv(t *testing.T) {
	t.Setenv("EVENTPIPE_KAFKA_PRODUCER_RETRY_ATTEMPTS", "7")
	t.Setenv("EVENTPIPE_KAFKA_PRODUCER_RETRY_INITIAL_BACKOFF", "300ms")
	t.Setenv("EVENTPIPE_KAFKA_PRODUCER_RETRY_MAX_BACKOFF", "8s")
	t.Setenv("EVENTPIPE_KAFKA_PRODUCER_RETRY_JITTER", "0.15")
	t.Setenv("EVENTPIPE_KAFKA_PRODUCER_PUBLISH_TIMEOUT", "3s")

	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	pr := cfg.Kafka.Producer
	if pr.Retry.Attempts != 7 {
		t.Errorf("attempts = %d, хочу 7", pr.Retry.Attempts)
	}
	if time.Duration(pr.Retry.InitialBackoff) != 300*time.Millisecond {
		t.Errorf("initial_backoff = %v, хочу 300ms", pr.Retry.InitialBackoff)
	}
	if time.Duration(pr.Retry.MaxBackoff) != 8*time.Second {
		t.Errorf("max_backoff = %v, хочу 8s", pr.Retry.MaxBackoff)
	}
	if pr.Retry.Jitter != 0.15 {
		t.Errorf("jitter = %v, хочу 0.15", pr.Retry.Jitter)
	}
	if time.Duration(pr.PublishTimeout) != 3*time.Second {
		t.Errorf("publish_timeout = %v, хочу 3s", pr.PublishTimeout)
	}
	// Соседние секции не затронуты: перекрытие адресное.
	if cfg.Retry.MaxAttempts != 5 {
		t.Errorf("retry.max_attempts = %d, хочу 5 (секция kafka.producer.retry не должна трогать retry)", cfg.Retry.MaxAttempts)
	}
}

// TestProducerRetryEnvInvalidValues — мусор в env роняет Load на старте,
// а не молча игнорируется (fail-closed на пути env → конфиг).
func TestProducerRetryEnvInvalidValues(t *testing.T) {
	cases := []struct {
		name string
		key  string
		val  string
	}{
		{"jitter не число", "EVENTPIPE_KAFKA_PRODUCER_RETRY_JITTER", "abc"},
		{"backoff не duration", "EVENTPIPE_KAFKA_PRODUCER_RETRY_INITIAL_BACKOFF", "soon"},
		{"attempts не число", "EVENTPIPE_KAFKA_PRODUCER_RETRY_ATTEMPTS", "many"},
		{"publish_timeout не duration", "EVENTPIPE_KAFKA_PRODUCER_PUBLISH_TIMEOUT", "100"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.key, tc.val)
			if _, err := Load(""); err == nil {
				t.Fatalf("Load с %s=%q прошёл, ждали ошибку", tc.key, tc.val)
			}
		})
	}
}

// TestValidateProducerRetryFailClosed — валидация ретрай-политики продюсера
// возвращает все проблемы сразу; граничные значения джиттера: 0 допустим,
// 1 и отрицательные — нет.
func TestValidateProducerRetryFailClosed(t *testing.T) {
	cfg := Default()
	cfg.Kafka.Producer.Retry.Attempts = 0
	cfg.Kafka.Producer.Retry.InitialBackoff = 0
	cfg.Kafka.Producer.Retry.MaxBackoff = -1
	cfg.Kafka.Producer.Retry.Jitter = 1.5
	cfg.Kafka.Producer.PublishTimeout = 0

	err := cfg.Validate()
	if err == nil {
		t.Fatal("ожидалась ошибка, получили nil")
	}
	for _, want := range []string{"attempts", "initial_backoff", "jitter", "publish_timeout"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("ошибка валидации не упомянула %q:\n%s", want, err.Error())
		}
	}

	// Границы: jitter=0 валиден, jitter=0.999 валиден.
	for _, j := range []float64{0, 0.999} {
		ok := Default()
		ok.Kafka.Producer.Retry.Jitter = j
		if err := ok.Validate(); err != nil {
			t.Errorf("jitter=%v должен проходить валидацию: %v", j, err)
		}
	}
	// jitter=1 ровно — невалиден: [1.0; 1.0] убивает джиттер и монотонность.
	bad := Default()
	bad.Kafka.Producer.Retry.Jitter = 1
	if err := bad.Validate(); err == nil {
		t.Error("jitter=1 должен ронять валидацию")
	}
}

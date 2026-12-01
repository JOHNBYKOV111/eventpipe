// Package config загружает конфигурацию eventpipe в порядке приоритета:
//
//	дефолты кода → YAML-файл → переменные окружения EVENTPIPE_*
//
// Невалидные значения детектируются на старте (Load), а не в рантайме.
// YAML-слой (тип Duration, разбор файла) живёт в yaml.go.
package config

import (
	"errors"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// EnvPrefix — префикс переменных окружения: EVENTPIPE_GRPC_PORT,
// EVENTPIPE_KAFKA_BROKERS, EVENTPIPE_REDIS_DEDUP_TTL и т.д.
const EnvPrefix = "EVENTPIPE_"

type Config struct {
	GRPCPort    int      `yaml:"grpc_port" env:"GRPC_PORT"`
	MetricsPort int      `yaml:"metrics_port" env:"METRICS_PORT"`
	Auth        Auth     `yaml:"auth" env:"AUTH"`
	Kafka       Kafka    `yaml:"kafka" env:"KAFKA"`
	Postgres    Postgres `yaml:"postgres" env:"POSTGRES"`
	Redis       Redis    `yaml:"redis" env:"REDIS"`
	Retry       Retry    `yaml:"retry" env:"RETRY"`
	DLQ         DLQ      `yaml:"dlq" env:"DLQ"`
}

// Auth — секция аутентификации ingest-сервиса. Пустой DevKey не валидируется
// здесь: fail-fast делает NewAuthenticator в cmd/ingestd, чтобы не требовать
// секрет в дефолтном конфиге и не ломать сборку конфига для остальных сервисов.
type Auth struct {
	DevKey string `yaml:"dev_key" env:"DEV_KEY"`
}

type Kafka struct {
	Brokers    []string `yaml:"brokers" env:"BROKERS"` // env: через запятую
	Topic      string   `yaml:"topic" env:"TOPIC"`
	Partitions int      `yaml:"partitions" env:"PARTITIONS"`
	GroupID    string   `yaml:"group_id" env:"GROUP_ID"`
	Producer   Producer `yaml:"producer" env:"PRODUCER"`
}

type Producer struct {
	MaxBufferedRecords int    `yaml:"max_buffered_records" env:"MAX_BUFFERED_RECORDS"`
	Acks               string `yaml:"acks" env:"ACKS"`
	Idempotent         bool   `yaml:"idempotent" env:"IDEMPOTENT"`

	// PublishTimeout — дедлайн одной попытки доставки, включает ожидание
	// acks=all. Перекрывает собой прежний пакетный produceRequestTimeout.
	PublishTimeout Duration `yaml:"publish_timeout" env:"PUBLISH_TIMEOUT"`

	// Retry — ретрай-политика публикации (П5): сетевые ошибки повторяются
	// с экспоненциальным бэкапом и джиттером; валидационные и контекстные
	// ошибки не ретраятся. Джиттер — доля отклонения от базы: 0.3 значит
	// [0.7x; 1.3x]. Верхняя граница открыта (>= 1 убило бы монотонность
	// роста), нижняя — 0: без джиттера.
	Retry ProducerRetry `yaml:"retry" env:"RETRY"`
}

type ProducerRetry struct {
	Attempts       int      `yaml:"attempts" env:"ATTEMPTS"`               // всего попыток, включая первую
	InitialBackoff Duration `yaml:"initial_backoff" env:"INITIAL_BACKOFF"` // база экспоненты
	MaxBackoff     Duration `yaml:"max_backoff" env:"MAX_BACKOFF"`         // потолок одного ожидания
	Jitter         float64  `yaml:"jitter" env:"JITTER"`                   // ±доля отклонения, [0; 1)
}

type Postgres struct {
	DSN        string `yaml:"dsn" env:"DSN"`
	MigrateDSN string `yaml:"migrate_dsn" env:"MIGRATE_DSN"`
	MaxConns   int    `yaml:"max_conns" env:"MAX_CONNS"`
}

type Redis struct {
	Addr     string   `yaml:"addr" env:"ADDR"`
	Password string   `yaml:"password" env:"PASSWORD"`
	DB       int      `yaml:"db" env:"DB"`
	DedupTTL Duration `yaml:"dedup_ttl" env:"DEDUP_TTL"`
}

type Retry struct {
	MaxAttempts    int      `yaml:"max_attempts" env:"MAX_ATTEMPTS"`
	InitialBackoff Duration `yaml:"initial_backoff" env:"INITIAL_BACKOFF"`
	MaxBackoff     Duration `yaml:"max_backoff" env:"MAX_BACKOFF"`
}

type DLQ struct {
	Topic string `yaml:"topic" env:"TOPIC"`
}

// durationType — кэш типа Duration для быстрого сравнения в applyEnv.
var durationType = reflect.TypeOf(Duration(0))

// Default возвращает конфиг, по смыслу совпадающий с
// configs/config.example.yaml. Порты и число партиций зафиксированы
// в одном месте — здесь; YAML и env лишь перекрывают их.
func Default() Config {
	return Config{
		GRPCPort:    50051,
		MetricsPort: 9090,
		Auth: Auth{
			DevKey: "", // пустой ключ — fail-fast при старте ingestd (NewAuthenticator)
		},
		Kafka: Kafka{
			Brokers:    []string{"localhost:9092"},
			Topic:      "events",
			Partitions: 6,
			GroupID:    "eventpipe-consumer",
			Producer: Producer{
				MaxBufferedRecords: 10000,
				Acks:               "all",
				Idempotent:         true,
				PublishTimeout:     Duration(10 * time.Second),
				Retry: ProducerRetry{
					Attempts:       5,
					InitialBackoff: Duration(200 * time.Millisecond),
					MaxBackoff:     Duration(5 * time.Second),
					Jitter:         0.3,
				},
			},
		},
		Postgres: Postgres{
			DSN:        "postgres://postgres:postgres@localhost:55432/eventpipe?sslmode=disable", //nolint:gosec // dev-дефолт, локальная БД без секретов
			MigrateDSN: "pgx5://postgres:postgres@localhost:55432/eventpipe?sslmode=disable",     //nolint:gosec // dev-дефолт, локальная БД без секретов
			MaxConns:   20,
		},
		Redis: Redis{
			Addr:     "localhost:56379",
			Password: "",
			DB:       0,
			DedupTTL: Duration(5 * time.Minute),
		},
		Retry: Retry{
			MaxAttempts:    5,
			InitialBackoff: Duration(100 * time.Millisecond),
			MaxBackoff:     Duration(2 * time.Second),
		},
		DLQ: DLQ{Topic: "events.dlq"},
	}
}

// Load собирает итоговую конфигурацию. Пустой path — конфиг только из
// дефолтов и env. Указанный, но отсутствующий файл — ошибка: опечатка в
// пути не должна проходить молча.
func Load(path string) (Config, error) {
	cfg := Default()

	if path != "" {
		data, err := os.ReadFile(path) //nolint:gosec // путь из конфига — это и есть загрузка конфига
		if err != nil {
			return Config{}, fmt.Errorf("config: read %s: %w", path, err)
		}
		// parseYAML перекрывает только явно указанные в файле ключи,
		// дефолты остаются нетронутыми.
		if err := parseYAML(data, &cfg); err != nil {
			return Config{}, fmt.Errorf("config: parse %s: %w", path, err)
		}
	}

	if err := applyEnv(EnvPrefix, reflect.ValueOf(&cfg).Elem()); err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate проверяет инварианты, которые не выражаются схемой YAML.
// Возвращает все найденные проблемы сразу, а не первую.
// auth.dev_key здесь не проверяется сознательно: секрет не живёт в дефолтах,
// его отсутствие ловит NewAuthenticator при старте ingestd.
func (c Config) Validate() error {
	var errs []error

	if c.GRPCPort <= 0 || c.GRPCPort > 65535 {
		errs = append(errs, fmt.Errorf("grpc_port %d вне диапазона 1–65535", c.GRPCPort))
	}
	if c.MetricsPort <= 0 || c.MetricsPort > 65535 {
		errs = append(errs, fmt.Errorf("metrics_port %d вне диапазона 1–65535", c.MetricsPort))
	}
	if c.GRPCPort == c.MetricsPort {
		errs = append(errs, fmt.Errorf("grpc_port и metrics_port совпадают: %d", c.GRPCPort))
	}
	if len(c.Kafka.Brokers) == 0 {
		errs = append(errs, errors.New("kafka.brokers пуст"))
	}
	if c.Kafka.Topic == "" {
		errs = append(errs, errors.New("kafka.topic пуст"))
	}
	if c.Kafka.Partitions <= 0 {
		errs = append(errs, fmt.Errorf("kafka.partitions = %d, ожидалось > 0", c.Kafka.Partitions))
	}

	pr := c.Kafka.Producer
	if pr.MaxBufferedRecords <= 0 {
		errs = append(errs, fmt.Errorf("kafka.producer.max_buffered_records = %d, ожидалось > 0", pr.MaxBufferedRecords))
	}
	if pr.PublishTimeout <= 0 {
		errs = append(errs, fmt.Errorf("kafka.producer.publish_timeout должен быть > 0, получено %v", pr.PublishTimeout))
	}
	if pr.Retry.Attempts < 1 {
		errs = append(errs, fmt.Errorf("kafka.producer.retry.attempts = %d, ожидалось >= 1", pr.Retry.Attempts))
	}
	if pr.Retry.InitialBackoff <= 0 || pr.Retry.MaxBackoff < pr.Retry.InitialBackoff {
		errs = append(errs, errors.New("kafka.producer.retry: требуется 0 < initial_backoff <= max_backoff"))
	}
	if pr.Retry.Jitter < 0 || pr.Retry.Jitter >= 1 {
		errs = append(errs, fmt.Errorf("kafka.producer.retry.jitter = %v, ожидалось в диапазоне [0; 1)", pr.Retry.Jitter))
	}

	if c.Postgres.DSN == "" {
		errs = append(errs, errors.New("postgres.dsn пуст"))
	}
	if c.Redis.Addr == "" {
		errs = append(errs, errors.New("redis.addr пуст"))
	}
	if c.Redis.DedupTTL <= 0 {
		errs = append(errs, errors.New("redis.dedup_ttl должен быть > 0"))
	}
	if c.Retry.MaxAttempts < 1 {
		errs = append(errs, fmt.Errorf("retry.max_attempts = %d, ожидалось >= 1", c.Retry.MaxAttempts))
	}
	if c.Retry.InitialBackoff <= 0 || c.Retry.MaxBackoff < c.Retry.InitialBackoff {
		errs = append(errs, errors.New("retry: требуется 0 < initial_backoff <= max_backoff"))
	}
	if c.DLQ.Topic == "" {
		errs = append(errs, errors.New("dlq.topic пуст"))
	}

	return errors.Join(errs...)
}

// applyEnv рекурсивно перекрывает поля конфига значениями EVENTPIPE_*.
// Вложенность строится из тегов env: поле Kafka.Partitions →
// EVENTPIPE_KAFKA_PARTITIONS. Срезы парсятся как список через запятую.
func applyEnv(prefix string, v reflect.Value) error {
	if v.Type() == durationType {
		if s, ok := os.LookupEnv(prefix); ok {
			d, err := time.ParseDuration(s)
			if err != nil {
				return fmt.Errorf("config: env %s: %w", prefix, err)
			}
			v.SetInt(int64(d))
		}
		return nil
	}

	switch v.Kind() {
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			name := v.Type().Field(i).Tag.Get("env")
			if name == "" || name == "-" {
				continue
			}
			f := v.Field(i)
			if f.Kind() == reflect.Struct {
				if err := applyEnv(prefix+name+"_", f); err != nil {
					return err
				}
				continue
			}
			if err := applyEnv(prefix+name, f); err != nil {
				return err
			}
		}
	case reflect.Slice:
		if s, ok := os.LookupEnv(prefix); ok {
			parts := strings.Split(s, ",")
			out := reflect.MakeSlice(v.Type(), len(parts), len(parts))
			for i, p := range parts {
				if err := setScalar(strings.TrimSpace(p), out.Index(i)); err != nil {
					return fmt.Errorf("config: env %s: %w", prefix, err)
				}
			}
			v.Set(out)
		}
	case reflect.Int, reflect.Int64, reflect.Float64, reflect.String, reflect.Bool:
		if s, ok := os.LookupEnv(prefix); ok {
			if err := setScalar(s, v); err != nil {
				return fmt.Errorf("config: env %s: %w", prefix, err)
			}
		}
	}
	return nil
}

func setScalar(s string, v reflect.Value) error {
	switch v.Kind() {
	case reflect.String:
		v.SetString(s)
	case reflect.Int, reflect.Int64:
		n, err := strconv.Atoi(s)
		if err != nil {
			return err
		}
		v.SetInt(int64(n))
	case reflect.Float64:
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return err
		}
		v.SetFloat(f)
	case reflect.Bool:
		b, err := strconv.ParseBool(s)
		if err != nil {
			return err
		}
		v.SetBool(b)
	default:
		return fmt.Errorf("неподдерживаемый тип %s", v.Type())
	}
	return nil
}

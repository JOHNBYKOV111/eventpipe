package testkit

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// RunID — уникальный суффикс ресурса (топик, consumer group, прокси):
// изоляция параллельных прогонов и чистка за собой.
func RunID(t *testing.T) string {
	t.Helper()
	// имя теста + наносекунды: два вызова в одном тесте дают разные ID
	return sanitizeTopic(t.Name()) + "-" + strconv.FormatInt(time.Now().UnixNano(), 36)
}

// sanitizeTopic приводит строку к допустимому имени топика Kafka:
// [a-zA-Z0-9._-], до 249 символов.
func sanitizeTopic(s string) string {
	if len(s) > 80 {
		s = s[len(s)-80:]
	}
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9',
			r == '-', r == '_', r == '.':
			return r
		default:
			return '-'
		}
	}, s)
}

// KafkaBrokers — адреса брокера для real-only тестов. Порядок поиска:
// TEST_KAFKA_BROKERS (конвенция существующего набора продюсера), затем
// EVENTPIPE_KAFKA_BROKERS и KAFKA_BROKERS. Без переменной — дефолт
// docker-compose; тест с недоступным брокером упадёт с понятной ошибкой.
func KafkaBrokers(t *testing.T) []string {
	t.Helper()
	for _, key := range []string{"TEST_KAFKA_BROKERS", "EVENTPIPE_KAFKA_BROKERS", "KAFKA_BROKERS"} {
		if raw := os.Getenv(key); strings.TrimSpace(raw) != "" {
			return strings.Split(raw, ",")
		}
	}
	return []string{"localhost:9092"}
}

// CreateTopic создаёт изолированный топик с partitions партициями,
// дожидается его появления в метаданных и ставит удаление в t.Cleanup.
// Число партиций задаёт тест: 1 — где распределение не важно (дешевле для
// контроллера под параллельным прогоном), 6 (продакшн-дефолт, AGENTS.md) —
// в тестах партиционирования, чтобы шардирование ключей совпадало с реальным.
func CreateTopic(ctx context.Context, t *testing.T, brokers []string, topic string, partitions int) {
	t.Helper()
	require.Positive(t, partitions, "partitions")

	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(t, err)
	defer cl.Close()

	admin := kadm.NewClient(cl)
	ctxCreate, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	//nolint:gosec // partitions >= 1 (validated выше) и ограничено тестовым дефолтом проекта
	_, err = admin.CreateTopics(ctxCreate, int32(partitions), 1, nil, topic)
	require.NoError(t, err, "создание топика %s", topic)

	// Дожидаемся метаданных: иначе продюсер может словить
	// UNKNOWN_TOPIC_OR_PARTITION на первой публикации. 30s — как
	// waitForTopic в produce-тестах: под полным параллельным прогоном
	// контроллер создаёт топики с задержкой, 10s не хватает.
	require.NoError(t, Poll(ctx, t, 30*time.Second, func() bool {
		md, err := admin.ListTopics(ctx)
		if err != nil {
			return false
		}
		_, ok := md[topic]
		return ok
	}), "топик %s не появился в метаданных", topic)

	t.Cleanup(func() {
		clDel, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
		if err != nil {
			return
		}
		defer clDel.Close()
		a := kadm.NewClient(clDel)
		dctx, dcancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer dcancel()
		_, _ = a.DeleteTopics(dctx, topic) // чистка за собой, ошибки при сносе не роняют тест
	})
}

// Poll ждёт выполнения условия до тайм-аута, опрашивая каждые 100 мс.
// Возвращает ошибку, если условие не выполнилось или истёк ctx.
// Внутри cond допустим t.Fatalf — тест упадёт немедленно.
func Poll(ctx context.Context, t *testing.T, timeout time.Duration, cond func() bool) error {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("условие не выполнилось за %s", timeout)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

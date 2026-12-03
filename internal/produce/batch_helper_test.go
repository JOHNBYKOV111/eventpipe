package produce

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/johnbykov1989/eventpipe/testkit"
)

// newTestProducer — хелпер для батч-тестов: изолированный run-ID топик
// (создание, ожидание метаданных и чистка за собой через testkit),
// производственный профиль testCfg и реальный продюсер.
// Топик доступен через prod.Topic().
func newTestProducer(t *testing.T) *Producer {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	brokers := testkit.KafkaBrokers(t)
	topic := "ep-batch-" + testkit.RunID(t)
	testkit.CreateTopic(ctx, t, brokers, topic, 1)

	cfg := testCfg(brokers, topic)
	prod, err := NewProducer(cfg)
	require.NoError(t, err, "конфигурация продюсера")
	t.Cleanup(prod.Close)

	return prod
}

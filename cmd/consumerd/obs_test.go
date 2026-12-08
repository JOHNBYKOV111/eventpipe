// obs_test.go — П24: реальная проверка lag-семантики опросчика consumerd.
//
// Real-only (правило 1): настоящий брокер из TEST_KAFKA_BROKERS (или
// дев-стенд :9092, конвенция e2e). Проверяется не «объект-заглушка»,
// а фактическая арифметика против Kafka:
//
//   - записей 5, committed нет → ep_consumer_lag = 5 (end − start);
//   - коммит offset 3 по партиции 0 → ep_consumer_lag = 2 (end − committed);
//   - DLQ-топик существует и пуст → ep_dlq_lag = 0 (hw − lw).
//
// Партиция фиксируется в записях (Partition: 0): lag-тест — о детерминизме
// арифметики, а не о распределении по партициям (его покрывают П7-тесты).
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/johnbykov1989/eventpipe/internal/obs/metrics"
	"github.com/johnbykov1989/eventpipe/testkit"
)

// lagBrokers — TEST_KAFKA_BROKERS либо дев-стенд (конвенция e2e: реальный
// dial, без фейков).
func lagBrokers(t *testing.T) []string {
	t.Helper()
	if env := os.Getenv("TEST_KAFKA_BROKERS"); env != "" {
		return strings.Split(env, ",")
	}
	return []string{"localhost:9092"}
}

func TestLagPoller_ConsumerLagAndDlq(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	bs := lagBrokers(t)
	run := fmt.Sprintf("%d", time.Now().UnixNano())
	topic := "lag-top-" + run
	dlqTopic := "lag-dlq-" + run
	group := "lag-grp-" + run

	testkit.CreateTopic(ctx, t, bs, topic, 2)
	testkit.CreateTopic(ctx, t, bs, dlqTopic, 1)

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(bs...),
		kgo.ConsumerGroup(group),
		kgo.DisableAutoCommit(),
	)
	require.NoError(t, err)
	t.Cleanup(cl.Close)

	// 5 записей в фиксированную партицию 0: ProduceSync синхронен —
	// к моменту возврата end offsets уже видны (acks=all П4).
	recs := make([]*kgo.Record, 0, 5)
	for i := 0; i < 5; i++ {
		recs = append(recs, &kgo.Record{
			Topic:     topic,
			Partition: 0,
			Key:       []byte("lag-src"),
			Value:     []byte(fmt.Sprintf(`{"id":"lag-%s-%d","type":"lag.smoke","payload":{"n":%d}}`, run, i, i)),
		})
	}
	require.NoError(t, cl.ProduceSync(ctx, recs...).FirstErr())

	consumerLag := metrics.NewLagGauge(metrics.MetricConsumerLag)
	dlqLag := metrics.NewLagGauge(metrics.MetricDlqLag)
	p := newLagPoller(cl, topic, group, dlqTopic, consumerLag, dlqLag, slog.Default())

	// Опрос 1: committed нет → lag = end − start = 5.
	p.poll(ctx)
	require.Equal(t, int64(5), consumerLag.Snapshot(),
		"без committed lag обязан считаться от start (AtStart-член)")
	require.Equal(t, int64(0), dlqLag.Snapshot(),
		"пустой DLQ-топик: hw = lw → lag 0")

	// Коммит offset 3 (следующий к обработке — конвенция consume.commitLoop):
	// обработано записи 0..2 → lag = 5 − 3 = 2.
	var cerr error
	cl.CommitOffsetsSync(ctx, map[string]map[int32]kgo.EpochOffset{
		topic: {0: {Offset: 3}},
	}, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, _ *kmsg.OffsetCommitResponse, err error) {
		cerr = err
	})
	require.NoError(t, cerr)

	p.poll(ctx)
	require.Equal(t, int64(2), consumerLag.Snapshot(),
		"после коммита lag = end − committed")
}

// TestLagPoller_Run_FirstPollImmediate — Run берёт первое значение сразу
// и завершается по отмене ctx: /metrics не молчит lagPollInterval после
// старта, а цикл не переживает shutdown.
func TestLagPoller_Run_FirstPollImmediate(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	bs := lagBrokers(t)
	run := fmt.Sprintf("%d", time.Now().UnixNano())
	topic := "lag-run-" + run

	testkit.CreateTopic(ctx, t, bs, topic, 1)

	cl, err := kgo.NewClient(kgo.SeedBrokers(bs...))
	require.NoError(t, err)
	t.Cleanup(cl.Close)

	recs := make([]*kgo.Record, 0, 2)
	for i := 0; i < 2; i++ {
		recs = append(recs, &kgo.Record{
			Topic:     topic,
			Partition: 0,
			Key:       []byte("lag-src"),
			Value:     []byte(fmt.Sprintf(`{"id":"lag-%s-%d","type":"lag.smoke","payload":{"n":%d}}`, run, i, i)),
		})
	}
	require.NoError(t, cl.ProduceSync(ctx, recs...).FirstErr())

	consumerLag := metrics.NewLagGauge(metrics.MetricConsumerLag)
	dlqLag := metrics.NewLagGauge(metrics.MetricDlqLag)
	p := newLagPoller(cl, topic, "lag-run-grp-"+run, topic+"-dlq", consumerLag, dlqLag, slog.Default())

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		p.Run(runCtx)
		close(done)
	}()

	require.Eventually(t, func() bool {
		return consumerLag.Snapshot() == 2
	}, 5*time.Second, 10*time.Millisecond,
		"Run обязан выставить gauge первым же poll до первого тика")

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run не завершился по отмене ctx")
	}
}

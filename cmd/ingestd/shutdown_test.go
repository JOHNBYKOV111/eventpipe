// shutdown_test.go — П21: graceful shutdown ingestd как реального процесса.
//
// Сценарий: свежесобранный ingestd на свободном порту, конкурентные
// реальные PublishBatch (в полёте) → после первого Ok-подтверждения
// SIGTERM — точка сигнала посреди полёта → все клиентские вызовы
// завершаются (дожатые GracefulStop'ом — Ok, оборванные — ошибка RPC;
// ни один не висит) → assertCleanExit: exit 0 — дожим gRPC, flush
// продюсера и Close прошли, процесс не завис (иначе поймал бы
// exitDeadline из main_test.go).
//
// Инвариант нуля потерь: каждая запись, по которой клиент получил Ok
// (acks=all внутри Publish подтверждён брокером до Ok), обязана быть в
// реальном топике — проверяется readback по id. Окружение at-least-once:
// вызовы, оборванные сигналом, могли частично опубликоваться до разрыва —
// поэтому readback допускает записи сверх Ok-набора (брокер подтвердил,
// клиент ответ не получил), но НЕ допускает чужих: все id в топике —
// префикс этого прогона.
//
// Точка сигнала недетерминирована — инвариант один при любом тайминге,
// предположений о тайминге нет (правило 6). «Медленный обработчик →
// логируется» и «горутины не текут» — юнит-уровень internal/consume/
// shutdown_test.go; процессно превышение дожима без замедления
// хендлера недетерминируемо — осознанная граница покрытия.
package main_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/johnbykov1989/eventpipe/internal/eventpipev1"
	"github.com/johnbykov1989/eventpipe/testkit"
)

const (
	// shutdownCallDeadline — per-call дедлайн клиента: вызов не висит даже
	// при зависшем дожиме (правило 6: реальное время).
	shutdownCallDeadline = 30 * time.Second
	// shutdownReadbackDeadline — дедлайн readback и ожидания первого Ok.
	shutdownReadbackDeadline = 30 * time.Second
	// shutdownBatchSize — событий в батче (в лимите П6).
	shutdownBatchSize = 10
	// shutdownBatches — конкурентных батчей в полёте.
	shutdownBatches = 8
)

// TestIngestd_ShutdownDuringPublish_NoLoss — П21 (DoD): SIGTERM во время
// активных публикаций → чистый shutdown → ноль потерь подтверждённых
// событий.
func TestIngestd_ShutdownDuringPublish_NoLoss(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	brokers := testkit.KafkaBrokers(t)
	run := testkit.RunID(t)
	topic := "ep-ingd-sd-" + run
	testkit.CreateTopic(ctx, t, brokers, topic, 1)

	// Изоляция (правило 3): свой порт gRPC, свой порт метрик (obs не
	// конфликтует с параллельными процессами), свой топик.
	port := freePort(t)
	env := []string{
		"EVENTPIPE_GRPC_PORT=" + strconv.Itoa(port),
		"EVENTPIPE_AUTH_DEV_KEY=" + testDevKey,
		"EVENTPIPE_METRICS_PORT=" + strconv.Itoa(freePort(t)),
		"EVENTPIPE_KAFKA_BROKERS=" + strings.Join(brokers, ","),
		"EVENTPIPE_KAFKA_TOPIC=" + topic,
	}

	bin := buildBinary(t, "cmd/ingestd")
	cmd := exec.Command(bin) //nolint:gosec // запуск только что собранного бинарника
	cmd.Env = append(os.Environ(), env...)
	logs := &syncBuffer{}
	cmd.Stdout = logs
	cmd.Stderr = logs

	if err := cmd.Start(); err != nil {
		t.Fatalf("start ingestd: %v", err)
	}
	defer func() {
		_ = cmd.Process.Kill() // страховка: тест падает — процесс не остаётся висеть
		_ = cmd.Wait()
	}()

	waitListening(t, port)

	conn, err := grpc.NewClient(
		"localhost:"+strconv.Itoa(port),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	defer conn.Close()
	client := eventpipev1.NewEventPipeClient(conn)
	callCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+testDevKey)

	// ---- Акт: конкурентные PublishBatch в полёте ----
	var mu sync.Mutex
	totalOk := 0
	okIDs := make(map[string]bool)
	firstOk := make(chan struct{}, 1)

	var wg sync.WaitGroup
	for b := 0; b < shutdownBatches; b++ {
		wg.Add(1)
		go func(b int) {
			defer wg.Done()

			events := make([]*eventpipev1.Event, shutdownBatchSize)
			for i := range events {
				events[i] = &eventpipev1.Event{
					Id:      fmt.Sprintf("ingd-sd-%s-%02d-%02d", run, b, i),
					Type:    "test",
					Payload: []byte(`{"k":"v"}`),
				}
			}
			cctx, ccancel := context.WithTimeout(callCtx, shutdownCallDeadline)
			defer ccancel()
			resp, err := client.PublishBatch(cctx, &eventpipev1.PublishBatchRequest{Events: events})
			if err != nil {
				// Оборванный вызов (UNAVAILABLE и прочее RPC-уровня): его
				// записи не судьёны Ok-клиенту — в подсчёт не идут. Инвариант
				// нуля потерь формулируется только по Ok-статусам.
				return
			}
			mu.Lock()
			for _, st := range resp.Statuses {
				if st.Ok {
					okIDs[events[st.Index].Id] = true
					totalOk++
				}
			}
			mu.Unlock()
			select {
			case firstOk <- struct{}{}:
			default:
			}
		}(b)
	}

	// Первое Ok-подтверждение: публикации реально идут — сигнал посреди полёта.
	select {
	case <-firstOk:
	case <-time.After(shutdownReadbackDeadline):
		t.Fatalf("ни один PublishBatch не завершился Ok за %v", shutdownReadbackDeadline)
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}

	// Все клиентские вызовы завершились: дожатые — Ok, оборванные — ошибка;
	// ни один не висит (per-call дедлайн + GracefulStop дожидает).
	wg.Wait()
	mu.Lock()
	ok := totalOk
	mu.Unlock()
	require.Greater(t, ok, 0,
		"хотя бы один батч должен завершиться Ok — иначе тест пустой")

	// exit 0: GracefulStop дожимает in-flight, flush дожимает буфер,
	// Close закрывает соединения; если бы процесс висел — assertCleanExit
	// упал бы по exitDeadline.
	assertCleanExit(t, cmd)

	// Порядок П21 дошёл до последней ступени: в логе есть и вход в
	// graceful shutdown, и финальная строка после flush/Close.
	logText := logs.String()
	require.Contains(t, logText, "ingestd: сигнал получен, graceful shutdown",
		"graceful shutdown должен начаться по сигналу")
	require.Contains(t, logText, "ingestd: продюсер закрыт",
		"порядок П21 должен дойти до последней ступени (flush → Close)")

	// ---- Readback: ноль потерь подтверждённых ----
	reader, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup("ingd-sd-readback-"+run),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	require.NoError(t, err)
	defer reader.Close()

	var wireIDs []string
	require.NoError(t, testkit.Poll(ctx, t, shutdownReadbackDeadline, func() bool {
		fs := reader.PollRecords(ctx, 1000)
		if fs.Err() != nil {
			t.Fatalf("ошибка чтения топика: %v", fs.Err())
		}
		fs.EachRecord(func(r *kgo.Record) {
			var rec struct {
				ID string `json:"id"`
			}
			if err := json.Unmarshal(r.Value, &rec); err == nil && rec.ID != "" {
				wireIDs = append(wireIDs, rec.ID)
			}
		})
		return len(wireIDs) >= ok
	}), "readback: в топике доехало %d записей, Ok-подтверждено %d", len(wireIDs), ok)

	wireSet := make(map[string]bool, len(wireIDs))
	for _, id := range wireIDs {
		wireSet[id] = true
	}
	// Ноль потерь: каждая Ok-запись на проводе.
	for id := range okIDs {
		require.True(t, wireSet[id],
			"Ok-подтверждённая запись %s не в Kafka — потери на пути flush/Close", id)
	}
	// Ноль чужих: топик изолированный — каждая запись принадлежит прогону
	// (сверх Ok-набора допускаются только записи оборванных вызовов).
	for _, id := range wireIDs {
		require.True(t, strings.HasPrefix(id, fmt.Sprintf("ingd-sd-%s-", run)),
			"в топике запись чужого происхождения: %q", id)
	}
	t.Logf("Ok-подтверждено %d записей — все на проводе; всего в топике %d (сверх — оборванные вызовы, at-least-once)",
		ok, len(wireIDs))
}

// shutdown_test.go — П21: graceful shutdown consumerd как реального
// процесса (SIGTERM, exit 0).
//
// Сценарий A (детерминированный, приём П20): батч дошёл до БД, коммитер
// растянут до 60s и не тикнул, Close не вызывался — точка «in-flight
// дописан, до коммита». SIGTERM здесь (в отличие от SIGKILL П20) запускает
// graceful-ветку: Run завершается (in-flight дожаты — их нет), финальный
// коммит CommitOnClose закоммичивает офсеты, pgxpool закрывается явно,
// DLQ-клиент — последним. Доказательство коммита — рестарт той же группы:
// дедуп-метрика рестарта показывает ноль перечитывания
// (ep_dedup_total{result="duplicate"} 0), а новый батч после рестарта
// доставляется от закоммиченного офсета — «дописан и закоммичен», ноль
// потерь, ноль дублей.
//
// Сценарий B (SIGTERM во время доставки, недетерминированная точка
// сигнала, но строгий итог): сигнал сразу после публикации — инвариант
// один при любом тайминге: процесс завершается чисто, финально в БД ровно
// batchSize строк — либо дожим дописал батч до exit, либо рестарт той же
// группы перечитал некоммиченное и дописал недостающее (дедуп П17 отсёк
// повторы). Ноль потерь, ноль дублей.
//
// «Пул закрыт» и «не висит молча» доказывается assertCleanExit: если бы
// pgxpool не закрывался, процесс не завершился бы в exitDeadline — и тест
// падал бы с фактическим дампом лога. «Медленный обработчик → логируется»
// — юнит-уровень internal/consume/shutdown_test.go (GraceExceeded/
// InterruptedBatches); процессно превышение дожима не детерминировать без
// замедления store-обработчика, осознанная граница покрытия.
package main_test

import (
	"context"
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/johnbykov1989/eventpipe/testkit"
)

const (
	// shutdownGrace — таймаут дожима in-flight из тестового конфига (DoD
	// П21: 2s). Перекрывает дефолт кода через EVENTPIPE_* (изоляция).
	shutdownGrace = "2s"

	// shutdownSecondBatch — второй батч после рестарта: доказательство,
	// что рестарт работает от закоммиченного офсета (новые события
	// доставляются, старый батч не перечитывается).
	shutdownSecondBatch = 5
)

// shutdownLogContains — проверка строки в логе завершённого процесса
// (procLog из main_test.go, тот же пакет main_test).
func shutdownLogContains(t *testing.T, pl *procLog, substr string) bool {
	t.Helper()
	pl.mu.Lock()
	defer pl.mu.Unlock()
	for _, l := range pl.lines {
		if strings.Contains(l, substr) {
			return true
		}
	}
	return false
}

// TestConsumerd_ShutdownAfterBatch_CommitsDrainedOffsets — П21 сценарий A:
// SIGTERM в детерминированной точке «батч обработан, офсеты не закоммичены»:
// exit 0, финальный коммит, рестарт той же группы — ноль повторной
// доставки, новые события доставляются от закоммиченного офсета.
func TestConsumerd_ShutdownAfterBatch_CommitsDrainedOffsets(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	bs := brokersFor(t)
	run := time.Now().UnixNano()
	topic := fmt.Sprintf("events-consd-shutdown-%d", run)
	group := fmt.Sprintf("g-consd-shutdown-%d", run)
	testkit.CreateTopic(ctx, t, bs, topic, 1)

	pg := testkit.NewPostgres(ctx, t)

	baseEnv := []string{
		"EVENTPIPE_KAFKA_BROKERS=" + strings.Join(bs, ","),
		"EVENTPIPE_KAFKA_TOPIC=" + topic,
		"EVENTPIPE_KAFKA_GROUP_ID=" + group,
		"EVENTPIPE_POSTGRES_DSN=" + pg.MigrateDSN,
		"EVENTPIPE_POSTGRES_MIGRATE_DSN=" + pg.MigrateDSN,
		"EVENTPIPE_REDIS_ADDR=" + testkit.RedisAddr(t),
		// Окно «после обработки, до коммита» детерминировано: коммитер не
		// тикнет никогда (приём kill_batch_test.go, П20).
		"EVENTPIPE_KAFKA_CONSUMER_COMMIT_INTERVAL=" + killCommitInterval,
		// Дожим in-flight — тестовый конфиг 2s (DoD П21).
		"EVENTPIPE_KAFKA_CONSUMER_SHUTDOWN_TIMEOUT=" + shutdownGrace,
	}

	// ---- Жизнь #1: батч в БД, офсеты не закоммичены, SIGTERM. ----
	metricsPort1 := freeMetricsPort(t)
	env1 := append(append([]string{}, baseEnv...),
		fmt.Sprintf("EVENTPIPE_METRICS_PORT=%d", metricsPort1))
	cmd1, pw1, pl1 := startProcess(t, env1)

	pl1.waitStarted(t)

	publishRecords(t, bs, topic, run, batchSize)

	start := time.Now()
	got := 0
	for {
		qerr := pg.Pool.QueryRow(ctx,
			"SELECT count(*) FROM events WHERE id LIKE $1",
			fmt.Sprintf("consd-%d-%%", run)).Scan(&got)
		if qerr == nil && got == batchSize {
			break
		}
		if time.Since(start) >= deliveryDeadline {
			pl1.dump(t, "батч не дошёл до БД")
			if qerr != nil {
				t.Fatalf("за %v запрос к events не заработал: %v", deliveryDeadline, qerr)
			}
			t.Fatalf("за %v в БД доехало %d/%d событий", deliveryDeadline, got, batchSize)
		}
		time.Sleep(pollStep)
	}
	t.Logf("батч %d/%d в БД за %v — SIGTERM до тика коммитера", got, batchSize, time.Since(start))

	processAlive(t, cmd1)

	// SIGTERM: graceful shutdown — в отличие от SIGKILL П20 финальный
	// коммит CommitOnClose выполняется.
	if err := cmd1.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	// exit 0 в дедлайн: пул закрыт, продюсер закрыт, дожим не висит
	// (если бы pgxpool не закрывался — процесс не завершился бы).
	assertCleanExit(t, cmd1, pl1)
	_ = pw1.Close()

	// Graceful-ветка прошла по назначению: дожим не превышался (in-flight
	// нет — батч уже в БД), финальный коммит без ошибок, чистый останов.
	require.False(t, shutdownLogContains(t, pl1, "дожим in-flight превышен"),
		"дожим не должен превышаться при отсутствии in-flight батчей")
	require.False(t, shutdownLogContains(t, pl1, "финальный коммит не удался"),
		"финальный коммит CommitOnClose обязан пройти без ошибок")
	require.True(t, shutdownLogContains(t, pl1, "остановлен чисто"),
		"graceful shutdown должен завершиться логом чистого останова")

	require.Equal(t, batchSize, dbCountByPrefix(t, ctx, pg, run),
		"батч в БД до рестарта: ноль потерь")

	// ---- Жизнь #2: рестарт той же группы. ----
	// Доказательство коммита: офсеты закоммичены финальным коммитом —
	// рестарт НЕ перечитывает батч (дедуп-метрика рестарта: ноль
	// дубликатов).
	metricsPort2 := freeMetricsPort(t)
	env2 := append(append([]string{}, baseEnv...),
		fmt.Sprintf("EVENTPIPE_METRICS_PORT=%d", metricsPort2))
	cmd2, pw2, pl2 := startProcess(t, env2)

	pl2.waitStarted(t)

	// Ноль перечитывания: DedupCounter экспортирует нулевые счётчики
	// (WritePrometheus печатает оба результата безусловно).
	pollDedupDuplicate(t, metricsPort2, 0)

	// Новый батч: рестарт доставляет его от закоммиченного офсета —
	// прямое доказательство, что финальный коммит первого процесса состоялся.
	publishRecords(t, bs, topic, run+1, shutdownSecondBatch)
	start = time.Now()
	got2 := 0
	for {
		qerr := pg.Pool.QueryRow(ctx,
			"SELECT count(*) FROM events WHERE id LIKE $1",
			fmt.Sprintf("consd-%d-%%", run+1)).Scan(&got2)
		if qerr == nil && got2 == shutdownSecondBatch {
			break
		}
		if time.Since(start) >= deliveryDeadline {
			pl2.dump(t, "второй батч не дошёл")
			if qerr != nil {
				t.Fatalf("за %v запрос к events не заработал: %v", deliveryDeadline, qerr)
			}
			t.Fatalf("за %v второй батч доехал %d/%d", deliveryDeadline, got2, shutdownSecondBatch)
		}
		time.Sleep(pollStep)
	}

	// Ноль дублей: старый батч не размножился в окне наблюдения.
	start = time.Now()
	for elapsed := time.Since(start); elapsed < quietWindow; elapsed = time.Since(start) {
		require.Equal(t, batchSize, dbCountByPrefix(t, ctx, pg, run),
			"рестарт задублировал первый батч: финальный коммит не состоялся")
		time.Sleep(pollStep)
	}
	t.Logf("рестарт доставил %d новых событий от закоммиченного офсета, старый батч не перечитан (ноль потерь, ноль дублей)",
		shutdownSecondBatch)

	if err := cmd2.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	assertCleanExit(t, cmd2, pl2)
	_ = pw2.Close()
}

// TestConsumerd_ShutdownDuringDelivery_NoLoss — П21 сценарий B: SIGTERM
// во время доставки (сигнал сразу после публикации). Точка сигнала
// недетерминирована (может поймать консюмер в poll/обработке/дожиме), но
// инвариант один при любом тайминге: exit 0 и финально ровно batchSize
// строк — дожим дописал батч до exit или рестарт перечитал некоммиченное
// и дописал недостающее. Ноль потерь, ноль дублей.
func TestConsumerd_ShutdownDuringDelivery_NoLoss(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	bs := brokersFor(t)
	run := time.Now().UnixNano()
	topic := fmt.Sprintf("events-consd-sdloss-%d", run)
	group := fmt.Sprintf("g-consd-sdloss-%d", run)
	testkit.CreateTopic(ctx, t, bs, topic, 1)

	pg := testkit.NewPostgres(ctx, t)

	baseEnv := []string{
		"EVENTPIPE_KAFKA_BROKERS=" + strings.Join(bs, ","),
		"EVENTPIPE_KAFKA_TOPIC=" + topic,
		"EVENTPIPE_KAFKA_GROUP_ID=" + group,
		"EVENTPIPE_POSTGRES_DSN=" + pg.MigrateDSN,
		"EVENTPIPE_POSTGRES_MIGRATE_DSN=" + pg.MigrateDSN,
		"EVENTPIPE_REDIS_ADDR=" + testkit.RedisAddr(t),
		"EVENTPIPE_KAFKA_CONSUMER_COMMIT_INTERVAL=" + killCommitInterval,
		"EVENTPIPE_KAFKA_CONSUMER_SHUTDOWN_TIMEOUT=" + shutdownGrace,
	}

	// ---- Жизнь #1: publish → немедленный SIGTERM (точка сигнала —
	// во время доставки/обработки с высокой вероятностью). ----
	cmd1, pw1, pl1 := startProcess(t, baseEnv)

	pl1.waitStarted(t)

	publishRecords(t, bs, topic, run, batchSize)

	// Сигнал без ожидания доставки: в отличие от сценария A — окно
	// доставки не ждём. assertCleanExit: graceful-ветка обязана погасить
	// процесс чисто в exitDeadline (дожим 2s + коммит + pool + продюсер).
	if err := cmd1.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	assertCleanExit(t, cmd1, pl1)
	_ = pw1.Close()

	// ---- Жизнь #2: рестарт той же группы: недоставленное доедет
	// (перечитывание), уже доставленное не задублируется. ----
	cmd2, pw2, pl2 := startProcess(t, baseEnv)

	pl2.waitStarted(t)

	start := time.Now()
	got := 0
	for {
		qerr := pg.Pool.QueryRow(ctx,
			"SELECT count(*) FROM events WHERE id LIKE $1",
			fmt.Sprintf("consd-%d-%%", run)).Scan(&got)
		if qerr == nil && got == batchSize {
			break
		}
		if time.Since(start) >= redeliveryDeadline {
			pl2.dump(t, "итоговый батч не доехал")
			if qerr != nil {
				t.Fatalf("за %v запрос к events не заработал: %v", redeliveryDeadline, qerr)
			}
			t.Fatalf("за %v в БД доехало %d/%d событий: потери после SIGTERM", redeliveryDeadline, got, batchSize)
		}
		time.Sleep(pollStep)
	}

	// Ноль дублей: count не растёт в окне наблюдения после достижения
	// инварианта.
	start = time.Now()
	for elapsed := time.Since(start); elapsed < quietWindow; elapsed = time.Since(start) {
		require.Equal(t, batchSize, dbCountByPrefix(t, ctx, pg, run),
			"дубликаты после SIGTERM-выключения: дедуп/индекс не отсекли повтор")
		time.Sleep(pollStep)
	}
	t.Logf("инвариант соблюдён: ровно %d строк в БД после SIGTERM во время доставки (ноль потерь, ноль дублей)",
		batchSize)

	if err := cmd2.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	assertCleanExit(t, cmd2, pl2)
	_ = pw2.Close()
}

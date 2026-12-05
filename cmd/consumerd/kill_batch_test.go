// kill_batch_test.go — П20: kill реального консюмера посреди батча.
//
// DoD: SIGKILL реального процесса consumerd между обработкой батча
// (декод + handler → Postgres) и коммитом офсетов → рестарт той же
// группы → повторная доставка батча → дедуп-фильтр П17 отсекает дубли
// до Postgres. Ноль потерь, ноль дублей в БД. В связке с KIP-848 это
// три уровня защиты: rebalance (П13/П15), kill (П20), дедуп (П17) —
// ключевой тест идемпотентности проекта.
//
// Детерминизм «между декодом и коммитом»: периодический коммит
// первого процесса растянут до 60s (EVENTPIPE_KAFKA_CONSUMER_COMMIT_
// INTERVAL) — он не тикнет никогда; финальный коммит (CommitOnClose)
// при SIGKILL не вызывается. Значит к моменту kill офсеты группы
// закоммичены не были, и рестарт обязан перечитать весь батч —
// без гонок и пауз-предположений (правило 6).
//
// Дедлайн ределивери: SIGKILL не шлёт LeaveGroup — мёртвый member сидит
// в группе до session timeout (~45s по умолчанию), партиция назначается
// рестарту только после его исключения; deliveryDeadline (30s) здесь —
// ложный фейл (поймано фактическим прогоном). redeliveryDeadline = 90s
// покрывает session timeout + rebalance + доставку с запасом.
//
// Доказательство повторной доставки — метрика дедупа рестарта:
// ep_dedup_total{result="duplicate"} == N (каждая перечитанная запись
// отсечена до хранилища). «Ноль дублей» — count по префиксу id в БД
// не растёт в окне наблюдения после рестарта.
package main_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/johnbykov1989/eventpipe/testkit"
)

const (
	// killCommitInterval — периодический коммит первого процесса: больше
	// любого времени жизни процесса в тесте → до SIGKILL офсеты группы
	// не закоммичены, рестарт перечитает батч целиком.
	killCommitInterval = "60s"

	// quietWindow — окно наблюдения «в БД ничего не добавилось» после
	// рестарта: перечитанный батч отсечён дедупом, count не растёт
	// (правило 6: polling с окном, а не мгновенная догадка).
	quietWindow = 2 * time.Second

	// redeliveryDeadline — дедлайн ределивери после SIGKILL: session
	// timeout (~45s) + rebalance + доставка, с запасом под параллельный
	// прогон. Обоснование — в заголовке файла.
	redeliveryDeadline = 90 * time.Second
)

// assertKilled — SIGKILL убивает процесс мгновенно: Wait возвращает
// ExitError со статусом «умер по сигналу». Это одновременно проверка,
// что graceful-ветка (и её финальный коммит) не выполнилась никогда.
func assertKilled(t *testing.T, cmd *exec.Cmd, pl *procLog) {
	t.Helper()

	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	select {
	case err := <-done:
		require.Error(t, err, "SIGKILL обязан завершить процесс с ошибкой ожидания")
		var ee *exec.ExitError
		require.True(t, asExitError(err, &ee), "ожидается ExitError: %v", err)
		ws, ok := ee.Sys().(syscall.WaitStatus)
		require.True(t, ok, "статус ожидания недоступен: %v", ee)
		require.True(t, ws.Signaled(), "процесс должен умереть по сигналу, а не завершиться чисто: %v", ee)
	case <-time.After(exitDeadline):
		_ = cmd.Process.Kill()
		pl.dump(t, "не умер после SIGKILL")
		t.Fatalf("процесс не умер за %v после SIGKILL", exitDeadline)
	}
}

// dbCountByPrefix — count(*) по префиксу id тестового батча в изолированной
// схеме (ids = consd-<run>-NN).
func dbCountByPrefix(t *testing.T, ctx context.Context, pg *testkit.Postgres, run int64) int {
	t.Helper()
	var n int
	require.NoError(t, pg.Pool.QueryRow(ctx,
		"SELECT count(*) FROM events WHERE id LIKE $1",
		fmt.Sprintf("consd-%d-%%", run)).Scan(&n))
	return n
}

// pollDedupDuplicate — polling метрики дедупа процесса с дедлайном
// (правило 6): ждали счётчик отсечённых дубликатов. Ошибки GET до
// готовности /metrics не фатальны — повторяем до дедлайна.
func pollDedupDuplicate(t *testing.T, port int, want int) {
	t.Helper()

	url := fmt.Sprintf("http://127.0.0.1:%d/metrics", port)
	start := time.Now()
	var body string
	for {
		resp, err := http.Get(url) //nolint:gosec,noctx // тестовый GET к локальному серверу, тело читается и закрывается ниже
		if err == nil {
			b, rerr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if rerr == nil {
				body = string(b)
				if strings.Contains(body, fmt.Sprintf(`ep_dedup_total{result="duplicate"} %d`, want)) {
					return
				}
			}
		}
		if time.Since(start) >= redeliveryDeadline {
			t.Fatalf("за %v в /metrics не появился ep_dedup_total{result=\"duplicate\"} %d:\n%s",
				redeliveryDeadline, want, body)
		}
		time.Sleep(pollStep)
	}
}

// TestConsumerd_KillMidbatch_IdempotentRedelivery — П20 (DoD):
// 1) первый процесс: батч 10 событий дошёл до БД, коммитер не тикнул;
// 2) SIGKILL — смерть без graceful-ветки (финальный коммит не выполнился);
// 3) рестарт той же группы: перечитал батч (AtStart — офсеты не были
// закоммичены), дедуп отсёк все записи до Postgres;
// 4) в БД ровно batchSize строк, count не растёт в окне наблюдения;
// 5) чистый SIGTERM рестарта.
func TestConsumerd_KillMidbatch_IdempotentRedelivery(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	bs := brokersFor(t)
	run := time.Now().UnixNano()
	topic := fmt.Sprintf("events-consd-kill-%d", run)
	group := fmt.Sprintf("g-consd-kill-%d", run)
	testkit.CreateTopic(ctx, t, bs, topic, 1)

	pg := testkit.NewPostgres(ctx, t)

	// pg.MigrateDSN — postgres:// с options search_path: годится и пулу,
	// и миграциям (см. TestConsumerd_ConsumeToPostgres, П14).
	baseEnv := []string{
		"EVENTPIPE_KAFKA_BROKERS=" + strings.Join(bs, ","),
		"EVENTPIPE_KAFKA_TOPIC=" + topic,
		"EVENTPIPE_KAFKA_GROUP_ID=" + group,
		"EVENTPIPE_POSTGRES_DSN=" + pg.MigrateDSN,
		"EVENTPIPE_POSTGRES_MIGRATE_DSN=" + pg.MigrateDSN,
		"EVENTPIPE_REDIS_ADDR=" + testkit.RedisAddr(t),
		// Окно «между декодом и коммитом» — детерминированное: коммитер
		// первого процесса не тикнет никогда (см. заголовок файла).
		"EVENTPIPE_KAFKA_CONSUMER_COMMIT_INTERVAL=" + killCommitInterval,
	}

	// ---- Жизнь #1: батч в БД, офсеты не закоммичены, SIGKILL. ----
	metricsPort1 := freeMetricsPort(t)
	env1 := append(append([]string{}, baseEnv...),
		fmt.Sprintf("EVENTPIPE_METRICS_PORT=%d", metricsPort1))
	cmd1, pw1, pl1 := startProcess(t, env1)

	pl1.waitStarted(t)

	publishRecords(t, bs, topic, run, batchSize)

	// Батч дошёл до БД: декод и обработчик прошли. Коммит ещё не тикнул —
	// момент ровно «между декодом и коммитом».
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
	t.Logf("батч %d/%d в БД за %v — kill до тика коммитера", got, batchSize, time.Since(start))

	processAlive(t, cmd1)

	// SIGKILL: мгновенная смерть, graceful-ветка не выполняется —
	// финальный коммит CommitOnClose не сработал никогда.
	if err := cmd1.Process.Kill(); err != nil {
		t.Fatalf("SIGKILL: %v", err)
	}
	assertKilled(t, cmd1, pl1)
	_ = pw1.Close()

	require.Equal(t, batchSize, dbCountByPrefix(t, ctx, pg, run),
		"батч должен сохраниться в БД до kill: ноль потерь")

	// ---- Жизнь #2: рестарт той же группы. ----
	// Офсеты группы не закоммичены (коммитер не тикнул, Close не был
	// вызван) → рестарт перечитывает батч с начала.
	metricsPort2 := freeMetricsPort(t)
	env2 := append(append([]string{}, baseEnv...),
		fmt.Sprintf("EVENTPIPE_METRICS_PORT=%d", metricsPort2))
	cmd2, pw2, pl2 := startProcess(t, env2)

	pl2.waitStarted(t)

	// Повторная доставка до хранилища — метрикой дедупа: все batchSize
	// перечитанных записей отсечены дедуп-фильтром до Postgres.
	pollDedupDuplicate(t, metricsPort2, batchSize)

	// Ноль дублей: count остался batchSize и не растёт в окне наблюдения.
	start = time.Now()
	for elapsed := time.Since(start); elapsed < quietWindow; elapsed = time.Since(start) {
		require.Equal(t, batchSize, dbCountByPrefix(t, ctx, pg, run),
			"рестарт задублировал батч: дедуп не отсёк повторную доставку")
		time.Sleep(pollStep)
	}
	t.Logf("рестарт перечитал и отсёк %d дубликатов, в БД ровно %d строк (ноль потерь, ноль дублей)",
		batchSize, dbCountByPrefix(t, ctx, pg, run))

	// Рестарт останавливается чисто: graceful-ветка работает там, где
	// работает SIGTERM (проверка П0 остаётся в силе и для перезапуска).
	if err := cmd2.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	assertCleanExit(t, cmd2, pl2)
	_ = pw2.Close()
}

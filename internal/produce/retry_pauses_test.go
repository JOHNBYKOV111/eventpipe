// retry_pauses_test.go — П18: интеграционный тест оболочки ретраев
// против реальной сети.
//
// Сценарий из ТЗ: связь рвётся (класс toxiproxy — реальный разрыв между
// туннелем и upstream) → попытки идут с реальными паузами из тестового
// конфига (10–50 мс) → замеры между попытками сверяются с формулой
// NextBackoff в допусках (нижняя граница жёсткая — пауза не может быть
// короче формулы; верхняя — допуск на -race/планировщик).
//
// Замер честный: каждая попытка — реальный dial/write/read через живой
// TCP-туннель; upstream в фазе 1 — реально закрытый порт (connection
// refused за туннелем), в фазе 2 — реально поднятый echo-сервер.
// Детерминированный джиттер (инъекция сида) даёт точное ожидание пауз:
// копия политики с тем же сидом вычисляет ожидания до прогона.
//
// Нижняя граница суммарного времени — сумма expected по той же формуле
// с тем же сидом, а не без-джиттерные константы: джиттер ужимает паузы
// вниз до 0.7x, и константная граница превращается в ложный фейл
// (правило: границы с джиттером считаются из той же формулы).
//
// Число попыток проверяется фактом: исчерпание — ровно Attempts вызовов
// op и wrapped «исчерпаны попытки (N)»; восстановление — Run завершается
// на ожидаемой попытке. Тест Publish через toxiproxy уже покрыт в П5;
// здесь объект проверки — оболочка (шов), стенд — реальная сеть (правило 2).
package produce

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/johnbykov1989/eventpipe/internal/retry"
)

// toxiTCPProxy — минимальный реальный TCP-туннель в классе toxiproxy:
// слушает локальный порт, каждый клиентский коннект релеит в текущий
// upstream до полного закрытия. Если upstream недоступен — клиентский
// коннект рвётся сразу: попытка получает EOF/RST — реальный сетевой
// отказ (правило 4), не мок. Это тот же класс отказа, что RedisProxy в
// testkit (П17); если testkit/toxiproxy.go (П5) уже даёт переадресуемый
// туннель — тест переключается на него одной правкой.
type toxiTCPProxy struct {
	ln net.Listener

	mu       sync.Mutex
	upstream string
	conns    []net.Conn
	wg       sync.WaitGroup
}

func newToxiTCPProxy(t *testing.T, upstream string) *toxiTCPProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &toxiTCPProxy{ln: ln, upstream: upstream}
	go p.acceptLoop()
	t.Cleanup(p.Close)
	return p
}

func (p *toxiTCPProxy) Addr() string { return p.ln.Addr().String() }

func (p *toxiTCPProxy) setUpstream(addr string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.upstream = addr
}

func (p *toxiTCPProxy) acceptLoop() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		p.conns = append(p.conns, c)
		p.mu.Unlock()
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.relay(c)
		}()
	}
}

// relay — дуплексная передача клиент↔upstream; недоступный upstream
// рвёт клиентский коннект немедленно.
func (p *toxiTCPProxy) relay(client net.Conn) {
	p.mu.Lock()
	upstream := p.upstream
	p.mu.Unlock()

	up, err := net.DialTimeout("tcp", upstream, 500*time.Millisecond)
	if err != nil {
		_ = client.Close()
		return
	}
	p.mu.Lock()
	p.conns = append(p.conns, up)
	p.mu.Unlock()

	go func() { _, _ = io.Copy(up, client) }()
	_, _ = io.Copy(client, up)
	_ = up.Close()
	_ = client.Close()
}

// Close — остановить туннель: закрыть слушатель и рвать все связи.
func (p *toxiTCPProxy) Close() {
	_ = p.ln.Close()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.wg.Wait()
}

// echoServer — реальный upstream, который вернулся после отказа: принимает
// 1 байт, отвечает тем же байтом и закрывает соединение. Реальный TCP-сервер,
// не мок: op может дочитать ответ только через живой путь туннель→upstream.
type echoServer struct {
	ln   net.Listener
	done chan struct{}
}

func newEchoServer(t *testing.T) *echoServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	e := &echoServer{ln: ln, done: make(chan struct{})}
	go e.acceptLoop()
	t.Cleanup(e.Close)
	return e
}

func (e *echoServer) Addr() string { return e.ln.Addr().String() }

func (e *echoServer) acceptLoop() {
	for {
		c, err := e.ln.Accept()
		if err != nil {
			close(e.done)
			return
		}
		go func() {
			defer func() { _ = c.Close() }()
			buf := make([]byte, 1)
			if _, err := c.Read(buf); err != nil {
				return
			}
			_, _ = c.Write(buf) // эхо: ровно то, что получил
		}()
	}
}

// Close — остановить echo-сервер.
func (e *echoServer) Close() {
	_ = e.ln.Close()
	<-e.done
}

// deadAddr — адрес реально закрытого порта: реальный connection refused
// за туннелем (тот же паттерн, что deadRedis в П17).
func deadAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())
	return addr
}

// attemptMarks — метки времени попыток: старт op и возврат op. Пауза
// между попытками i и i+1 — start[i+1] - end[i]: именно её сверяем
// с формулой.
type attemptMarks struct {
	mu    sync.Mutex
	start []time.Time
	end   []time.Time
}

func (m *attemptMarks) markStart() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.start = append(m.start, time.Now())
}

func (m *attemptMarks) markEnd() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.end = append(m.end, time.Now())
}

func (m *attemptMarks) n() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.end)
}

func (m *attemptMarks) pause(i int) time.Duration { // между попытками i и i+1 (0-based)
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.start[i+1].Sub(m.end[i])
}

// expectedPauses — ожидание по формуле: копия политики с тем же сидом
// даёт идентичную последовательность джиттера, значит NextBackoff(1..n)
// — точные ожидаемые паузы между попытками.
func expectedPauses(attempts int, initial, max time.Duration, jitter float64, seed int64) []time.Duration {
	expect := retry.NewPolicyWithRand(attempts, initial, max, jitter, rand.New(rand.NewSource(seed))) //nolint:gosec // детерминированный seed для теста джиттера, крипто-стойкость не нужна
	out := make([]time.Duration, attempts-1)
	for i := range out {
		out[i] = expect.NextBackoff(i + 1)
	}
	return out
}

// sumExpected — точная сумма пауз по формуле (нижняя граница elapsed).
func sumExpected(expected []time.Duration) time.Duration {
	var s time.Duration
	for _, d := range expected {
		s += d
	}
	return s
}

// requirePausesMatchFormula — сверка фактических пауз с формулой:
// нижняя граница жёсткая (waitPause не короче дедлайна таймера),
// верхняя — допуск на -race и планировщик.
func requirePausesMatchFormula(t *testing.T, m *attemptMarks, expected []time.Duration) {
	t.Helper()
	require.Equal(t, len(expected)+1, m.n(), "число попыток должно соответствовать сценарию")
	for i, want := range expected {
		got := m.pause(i)
		require.GreaterOrEqual(t, got, want,
			"пауза %d короче формулы: got %v, формула %v", i+1, got, want)
		require.LessOrEqual(t, got, want+50*time.Millisecond,
			"пауза %d вне допуска формулы: got %v, формула %v (+50ms допуск)", i+1, got, want)
	}
}

// TestRetryPauses_UpstreamOutageThenRecovery — сценарий ТЗ: связь рвётся
// (upstream недоступен за туннелем) → попытки 1–2 реально падают с
// реальными паузами по формуле → upstream возвращается (echo-сервер) →
// попытка 3 успешна, Run завершается. Число попыток — ровно 3.
func TestRetryPauses_UpstreamOutageThenRecovery(t *testing.T) {
	t.Parallel()

	const (
		attempts = 5
		initial  = 10 * time.Millisecond // тестовый конфиг: 10–50 мс
		max      = 50 * time.Millisecond
		jitter   = 0.3
	)
	const seed = int64(42)

	proxy := newToxiTCPProxy(t, deadAddr(t))
	echo := newEchoServer(t)
	var calls atomic.Int64
	marks := &attemptMarks{}

	op := func() error {
		marks.markStart()
		defer marks.markEnd()
		n := int(calls.Add(1))
		if n == 3 {
			// Upstream «восстановился» до третьей попытки — реальный
			// сервер начинает принимать соединения.
			proxy.setUpstream(echo.Addr())
		}
		conn, err := net.DialTimeout("tcp", proxy.Addr(), 500*time.Millisecond)
		if err != nil {
			return fmt.Errorf("dial через туннель: %w", err)
		}
		defer func() { _ = conn.Close() }()
		_ = conn.SetDeadline(time.Now().Add(500 * time.Millisecond))
		if _, err := conn.Write([]byte("p")); err != nil {
			return fmt.Errorf("write через туннель: %w", err)
		}
		buf := make([]byte, 1)
		if _, err := conn.Read(buf); err != nil {
			return fmt.Errorf("read через туннель: %w", err)
		}
		return nil
	}

	p := retry.NewPolicyWithRand(attempts, initial, max, jitter, rand.New(rand.NewSource(seed))) //nolint:gosec // детерминированный seed для замера пауз, крипто-стойкость не нужна
	expected := expectedPauses(attempts, initial, max, jitter, seed)

	start := time.Now()
	err := p.Run(context.Background(), op, func(error) bool { return true })
	elapsed := time.Since(start)

	require.NoError(t, err, "восстановленный upstream должен завершить Run успехом на попытке 3")
	require.EqualValues(t, 3, calls.Load(), "ровно 3 попытки: 2 неудачных + 1 успешная после восстановления")
	requirePausesMatchFormula(t, marks, expected[:2])
	// Нижняя граница — точная сумма пауз по формуле (джиттер учтён сидом):
	// «без-джиттерные» 30ms были ошибкой — с Jitter=0.3 минимум 0.7x.
	require.GreaterOrEqual(t, elapsed, sumExpected(expected[:2]),
		"нижняя граница — сумма пауз по формуле")
	require.Less(t, elapsed, sumExpected(expected[:2])+200*time.Millisecond,
		"общее время в допуске (паузы из тестового конфига + запас на -race)")
}

// TestRetryPauses_ExhaustionAllAttemptsFail — все попытки падают (связь
// не восстанавливается): Run исчерпывает ровно Attempts попыток с
// реальными паузами, сверяемыми с формулой на каждом шаге; итог —
// wrapped «исчерпаны попытки (N)» с исходной ошибкой в цепочке.
func TestRetryPauses_ExhaustionAllAttemptsFail(t *testing.T) {
	t.Parallel()

	const (
		attempts = 5
		initial  = 10 * time.Millisecond
		max      = 50 * time.Millisecond
		jitter   = 0.3
	)
	const seed = int64(7)

	proxy := newToxiTCPProxy(t, deadAddr(t))
	var calls atomic.Int64
	marks := &attemptMarks{}

	op := func() error {
		marks.markStart()
		defer marks.markEnd()
		calls.Add(1)
		conn, err := net.DialTimeout("tcp", proxy.Addr(), 500*time.Millisecond)
		if err != nil {
			return fmt.Errorf("dial через туннель: %w", err)
		}
		defer func() { _ = conn.Close() }()
		_ = conn.SetDeadline(time.Now().Add(500 * time.Millisecond))
		if _, err := conn.Write([]byte("p")); err != nil {
			return fmt.Errorf("write через туннель: %w", err)
		}
		buf := make([]byte, 1)
		if _, err := conn.Read(buf); err != nil {
			return fmt.Errorf("read через туннель: %w", err)
		}
		return nil
	}

	p := retry.NewPolicyWithRand(attempts, initial, max, jitter, rand.New(rand.NewSource(seed))) //nolint:gosec // детерминированный seed для замера пауз, крипто-стойкость не нужна
	expected := expectedPauses(attempts, initial, max, jitter, seed)

	start := time.Now()
	err := p.Run(context.Background(), op, func(error) bool { return true })
	elapsed := time.Since(start)

	require.Error(t, err)
	require.Contains(t, err.Error(), "исчерпаны попытки (5)")
	// Исходный сетевой отказ доезжает в цепочке через wrapped ошибку:
	// «read через туннель» — признак реального EOF/RST за туннелем.
	require.Contains(t, err.Error(), "read через туннель", "исходная ошибка сети не потерялась в Run-обёртке")
	require.EqualValues(t, attempts, calls.Load(), "ровно Attempts попыток до исчерпания")
	requirePausesMatchFormula(t, marks, expected)
	// Нижняя граница — точная сумма пауз по формуле (джиттер учтён сидом:
	// 150ms без джиттера было ошибкой — с Jitter=0.3 минимум 0.7x).
	require.GreaterOrEqual(t, elapsed, sumExpected(expected),
		"нижняя граница — сумма пауз по формуле")
	require.Less(t, elapsed, sumExpected(expected)*5,
		"верхняя граница — 5x допуск на -race")
}

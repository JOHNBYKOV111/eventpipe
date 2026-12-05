// redis_proxy.go — реальный разрыв соединения с Redis для kill-тестов
// (П17). Docker из тестов в CI недоступен, поэтому «умерший Redis»
// воспроизводится честно на сетевом уровне: локальный TCP-туннель к
// живому Redis; Kill() закрывает листенер и все активные соединения —
// клиенты получают разрывы и dial refused, как при смерти процесса.
// Это инструмент управления отказом (как toxiproxy в П4/П8), а не мок:
// Redis настоящий, сеть настоящая, отказ — настоящий.
//
// Жизненный цикл: StartRedisProxy → тесты работают через Addr() →
// Kill() (Redis «умер») → fail-open ветка дедуп-фильтра → Reopen()
// (Redis «вернулся») → дедуп снова активен. Cleanup закрывает всё.
package testkit

import (
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// RedisProxy — управляемый TCP-туннель клиент→Redis с возможностью
// реального разрыва (Kill) и восстановления (Reopen).
type RedisProxy struct {
	upstream string

	mu       sync.Mutex
	ln       net.Listener          // nil после Kill до Reopen
	lastAddr string                // адрес, на который обязан вернуться Reopen
	conns    map[net.Conn]net.Conn // client → upstream
}

// StartRedisProxy поднимает туннель и возвращает дескриптор. Cleanup
// закрывает листенер и соединения.
func StartRedisProxy(t *testing.T, upstream string) *RedisProxy {
	t.Helper()
	p := &RedisProxy{upstream: upstream, conns: make(map[net.Conn]net.Conn)}
	require.NoError(t, p.listenOn("127.0.0.1:0"), "redis proxy: listen")
	t.Cleanup(p.Close)
	return p
}

// Addr — адрес туннеля: redis-клиент теста подключается сюда. Адрес
// стабилен: Reopen возвращает туннель на тот же порт, чтобы живой
// redis-клиент переподключился сам (пул go-redis восстанавливает
// соединения после разрыва).
func (p *RedisProxy) Addr() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lastAddr
}

// listenOn открывает листенер на заданном адресе ("127.0.0.1:0" — первый
// запуск, lastAddr — Reopen) и запускает цикл приёма соединений.
func (p *RedisProxy) listenOn(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.ln = ln
	p.lastAddr = ln.Addr().String()
	p.mu.Unlock()
	go p.acceptLoop(ln)
	return nil
}

// acceptLoop принимает клиентов и туннелирует их в upstream. Ошибка
// Accept после закрытия листенера (Kill/Close) — штатное завершение.
func (p *RedisProxy) acceptLoop(ln net.Listener) {
	for {
		client, err := ln.Accept()
		if err != nil {
			return // листенер закрыт: Kill/Reopen/Cleanup
		}
		up, err := net.DialTimeout("tcp", p.upstream, 5*time.Second)
		if err != nil {
			_ = client.Close() // upstream недоступен — клиент получит разрыв
			continue
		}
		p.track(client, up)
		go p.relay(client, up)
	}
}

// relay копирует трафик в обе стороны до первого разрыва; закрытие одной
// стороны рвёт и вторую (io.Copy вернёт ошибку на закрытом conn).
func (p *RedisProxy) relay(client, up net.Conn) {
	defer p.untrack(client)
	done := make(chan struct{}, 2)
	pipe := func(dst, src net.Conn) {
		_, _ = io.Copy(dst, src)
		_ = dst.Close()
		_ = src.Close()
		done <- struct{}{}
	}
	go pipe(up, client)
	go pipe(client, up)
	<-done
	<-done
}

func (p *RedisProxy) track(client, up net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.conns[client] = up
}

func (p *RedisProxy) untrack(client net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.conns, client)
}

// Kill — «Redis умер»: закрыть листенер (новые dial'ы — refused) и
// разорвать все активные соединения (живые клиенты — io.EOF). После
// Kill можно Reopen. Идемпотентен.
func (p *RedisProxy) Kill() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ln != nil {
		_ = p.ln.Close()
		p.ln = nil
	}
	for client, up := range p.conns {
		_ = client.Close()
		_ = up.Close()
	}
	p.conns = make(map[net.Conn]net.Conn)
}

// Reopen — «Redis вернулся»: туннель принимает соединения на ТОМ ЖЕ
// адресе, что и до Kill: клиент переиспользует прежний Addr() и
// переподключается сам. Redis при этом никто не трогал — только канал.
func (p *RedisProxy) Reopen() {
	p.mu.Lock()
	addr, live := p.lastAddr, p.ln != nil
	p.mu.Unlock()
	if live || addr == "" {
		return
	}
	// Эпемемерный порт только что закрыт — конфликт практически
	// невозможен; реальный конфликт тест увидит как dial refused и
	// упадёт честно на дедлайне.
	_ = p.listenOn(addr)
}

// Close — финальная зачистка (t.Cleanup): Kill закрывает листенер и
// соединения; горутины релеев завершаются на закрытых conn сами.
func (p *RedisProxy) Close() {
	p.Kill()
}

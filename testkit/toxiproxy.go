package testkit

import (
	"net"
	"os"
	"testing"

	client "github.com/Shopify/toxiproxy/v2/client"
	"github.com/stretchr/testify/require"
)

// Toxi — тонкая обёртка над API toxiproxy для real-only тестов (правила 3/4/6):
// рвём связь с брокером не симуляцией, а реальным сетевым отказом.
// Хелперы тестируются ЧЕРЕЗ ИСПОЛЬЗОВАНИЕ в e2e/ и интеграционных тестах
// (AGENTS.md), собственного юнит-набора не имеют.
type Toxi struct {
	t *testing.T
	c *client.Client
}

// NewToxi подключается к toxiproxy из docker-compose.chaos.yaml.
// Стенд поднимается через Makefile up (профиль chaos).
func NewToxi(t *testing.T) *Toxi {
	t.Helper()

	c := client.NewClient(ToxiAddr())
	// Проверяем связь сразу, а не в момент первого отказа — иначе тест
	// узнает о неработающем стенде из загадочного таймаута в середине.
	_, err := c.Proxies()
	require.NoError(t, err, "toxiproxy недоступен на %s — поднимите chaos-стенд (make up)", ToxiAddr())

	return &Toxi{t: t, c: c}
}

// ToxiAddr — адрес toxiproxy; берётся из окружения, чтобы CI и локальный стенд
// могли отличаться. Дефолт совпадает с docker-compose.chaos.yaml.
func ToxiAddr() string {
	if addr := envOr("EVENTPIPE_TOXIPROXY_ADDR", ""); addr != "" {
		return addr
	}
	return "localhost:8474"
}

// KafkaProxy создаёт прокси-вход к брокеру и возвращает его и адрес
// "host:port", пригодный как SeedBrokers. Имя прокси уникально per-run —
// изоляция, как у топиков с run ID.
func (x *Toxi) KafkaProxy(t *testing.T, target string) (*client.Proxy, string) {
	t.Helper()

	name := "ep-" + RunID(t)
	listen := "0.0.0.0:0" // случайный порт внутри сети стенда (chaos-режим)
	if port := envOr("EVENTPIPE_TOXI_PORT", ""); port != "" {
		listen = "0.0.0.0:" + port // фиксированный порт, замапленный наружу (host-запуск)
	}
	p, err := x.c.CreateProxy(name, listen, target)
	require.NoError(t, err, "создание прокси %s → %s", name, target)

	t.Cleanup(func() {
		_ = p.Delete() // чистка за собой, как топики с run ID
	})

	_, port, err := net.SplitHostPort(p.Listen)
	require.NoError(t, err, "разбор listen-адреса прокси %q", p.Listen)

	return p, net.JoinHostPort("127.0.0.1", port)
}

// Cut полностью закрывает вход прокси: клиенты получают отказ в соединении.
// Это самый грубый и самый детерминированный сетевой отказ — не hang и не
// частичный битый пакет, а ясная недоступность.
func (x *Toxi) Cut(t *testing.T, p *client.Proxy) {
	t.Helper()
	require.NoError(t, p.Disable(), "отключение прокси %q", p.Name)
}

// Restore снова открывает вход — тест проверяет восстановление, а не только отказ.
func (x *Toxi) Restore(t *testing.T, p *client.Proxy) {
	t.Helper()
	require.NoError(t, p.Enable(), "включение прокси %q", p.Name)
}

// AddLatency задерживает каждый пакет на delay — тормоз, но не разрыв.
// Для сценариев «долго отвечает, но отвечает» (backpressure, ретраи П18).
func (x *Toxi) AddLatency(t *testing.T, p *client.Proxy, name string, delayMs int) {
	t.Helper()
	_, err := p.AddToxic(name, "downstream", "latency", 1.0, client.Attributes{
		"latency": delayMs,
	})
	require.NoError(t, err, "добавление токсика latency(%d ms) к %q", delayMs, p.Name)
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

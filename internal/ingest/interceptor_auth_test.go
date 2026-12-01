// Package ingest — gRPC-сервер ингеста событий.
package ingest

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// В тестах используется реальный сервер + реальный клиент через bufconn.
// Никаких моков интерсептора: проверяется полный путь — клиент кладёт
// метадату, сервер прогоняет её через Authenticator и отдаёт реальный ответ.
// Служебный сервис health взят как самый дешёвый целевой метод: он не трогает
// ни Kafka, ни PostgreSQL, ни Redis.

const (
	testDevKey = "epk-test-local-only-0123456789abcdef"
	bufSize    = 1024 * 1024
	dialWait   = 2 * time.Second
)

// newAuthServer поднимает реальный gRPC-сервер с цепочкой интерсепторов
// ровно так, как это делает main.go: auth первым, затем остальные.
// Возвращает клиентское соединение и функцию очистки.
//
//nolint:unparam // devKey всегда testDevKey, но оставляем для гибкости тестов
func newAuthServer(t *testing.T, devKey string) (*grpc.ClientConn, func()) {
	t.Helper()

	auth, err := NewAuthenticator(devKey)
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	lis := bufconn.Listen(bufSize)
	srv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			auth.UnaryServerInterceptor(),
		),
		grpc.ChainStreamInterceptor(
			auth.StreamServerInterceptor(),
		),
	)
	healthpb.RegisterHealthServer(srv, health.NewServer())

	go func() {
		_ = srv.Serve(lis)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), dialWait)
	defer cancel()
	//nolint:staticcheck // DialContext и WithBlock deprecated, но нужны для bufconn
	conn, err := grpc.DialContext(ctx, "bufconn-test",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(), //nolint:staticcheck
	)
	if err != nil {
		srv.Stop()
		t.Fatalf("grpc.DialContext: %v", err)
	}

	cleanup := func() {
		_ = conn.Close()
		srv.Stop()
	}
	return conn, cleanup
}

// authMD собирает метадату авторизации в контракте "Bearer epk-...".
func authMD(token string) metadata.MD {
	return metadata.Pairs("authorization", "Bearer "+token)
}

// wantUnauthenticated — единая проверка кода и текста ошибки. Текст должен быть
// одинаковым во всех отказных сценариях: иначе клиент получает оракул,
// по которому можно отличить «нет заголовка» от «битый ключ».
func wantUnauthenticated(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected UNAUTHENTICATED, got nil error")
	}
	st, ok := statusFromError(err)
	if !ok {
		t.Fatalf("expected grpc status error, got %T: %v", err, err)
	}
	if st.Code() != codes.Unauthenticated {
		t.Fatalf("expected codes.Unauthenticated, got %v (%s)", st.Code(), st.Message())
	}
	if st.Message() != unauthenticatedMsg {
		t.Fatalf("leaky error message: got %q, want constant %q", st.Message(), unauthenticatedMsg)
	}
}

// statusFromError — единственный корректный способ вытащить *status.Status из
// error: через status.FromError. У *status.Error нет публичных методов Code()
// и Message(), поэтому прямой type assertion на интерфейс не работает.
func statusFromError(err error) (*status.Status, bool) {
	return status.FromError(err)
}

// healthUnary — дешёвый unary-вызов через реального клиента.
func healthUnary(t *testing.T, conn *grpc.ClientConn, md metadata.MD) error {
	t.Helper()
	client := healthpb.NewHealthClient(conn)
	ctx := context.Background()
	if md != nil {
		ctx = metadata.NewOutgoingContext(ctx, md)
	}
	cctx, cancel := context.WithTimeout(ctx, dialWait)
	defer cancel()
	_, err := client.Check(cctx, &healthpb.HealthCheckRequest{})
	return err
}

// TestAuth_MissingKey: запрос без метаданных → UNAUTHENTICATED.
func TestAuth_MissingKey(t *testing.T) {
	conn, cleanup := newAuthServer(t, testDevKey)
	defer cleanup()

	wantUnauthenticated(t, healthUnary(t, conn, nil))
}

// TestAuth_ValidKey: корректный Bearer epk-... → вызов проходит.
func TestAuth_ValidKey(t *testing.T) {
	conn, cleanup := newAuthServer(t, testDevKey)
	defer cleanup()

	if err := healthUnary(t, conn, authMD(testDevKey)); err != nil {
		t.Fatalf("valid key rejected: %v", err)
	}
}

// TestAuth_InvalidKey: неверный ключ → UNAUTHENTICATED, текст ошибки тот же,
// что и при отсутствии заголовка (проверка отсутствия оракула).
func TestAuth_InvalidKey(t *testing.T) {
	conn, cleanup := newAuthServer(t, testDevKey)
	defer cleanup()

	err := healthUnary(t, conn, authMD("epk-wrong-key-000000000000000000"))
	wantUnauthenticated(t, err)
}

// TestAuth_MalformedCredentials: перебор искажённых заголовков — каждый
// должен попадать в один и тот же отказ.
func TestAuth_MalformedCredentials(t *testing.T) {
	cases := []struct {
		name  string
		value string
	}{
		{"no_bearer_scheme", testDevKey},
		{"bearer_without_epk_prefix", "Bearer wrong-format-key"},
		{"bearer_empty_token", "Bearer "},
		{"bearer_only_prefix", "Bearer epk-"},
		{"lowercase_bearer", "bearer " + testDevKey},
		{"extra_whitespace", " Bearer " + testDevKey},
		{"epk_prefix_in_scheme", "Bearer epk- " + testDevKey},
		{"full_key_as_token_with_spaces", "Bearer " + testDevKey + " "},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			conn, cleanup := newAuthServer(t, testDevKey)
			defer cleanup()

			md := metadata.Pairs("authorization", tc.value)
			wantUnauthenticated(t, healthUnary(t, conn, md))
		})
	}
}

// TestAuth_NoOracle: отказ без заголовка и отказ с битым ключом должны быть
// неотличимы и по коду, и по тексту — иначе тесты «молча» разрешат утечку.
func TestAuth_NoOracle(t *testing.T) {
	conn, cleanup := newAuthServer(t, testDevKey)
	defer cleanup()

	errMissing := healthUnary(t, conn, nil)
	errInvalid := healthUnary(t, conn, authMD("epk-not-the-key-000000000000000"))
	wantUnauthenticated(t, errMissing)
	wantUnauthenticated(t, errInvalid)

	stMissing, _ := statusFromError(errMissing)
	stInvalid, _ := statusFromError(errInvalid)
	if stMissing.Message() != stInvalid.Message() {
		t.Fatalf("oracle leak: %q vs %q", stMissing.Message(), stInvalid.Message())
	}
}

// TestAuth_Stream: server-streaming метод проходит тот же интерсептор.
// Без ключа стрим отклонён, с ключом — открывается и отвечает.
func TestAuth_Stream(t *testing.T) {
	t.Run("without_key_rejected", func(t *testing.T) {
		conn, cleanup := newAuthServer(t, testDevKey)
		defer cleanup()

		client := healthpb.NewHealthClient(conn)
		cctx, cancel := context.WithTimeout(context.Background(), dialWait)
		defer cancel()
		watch, err := client.Watch(cctx, &healthpb.HealthCheckRequest{})
		if err != nil {
			// отказ до установления стрима — приемлемый и ожидаемый исход
			wantUnauthenticated(t, err)
			return
		}
		// если отказ пришёл уже по стриму — читаем первый Recv
		if _, err := watch.Recv(); err == nil {
			t.Fatal("expected stream rejection, got first message")
		} else {
			wantUnauthenticated(t, err)
		}
	})

	t.Run("with_key_ok", func(t *testing.T) {
		conn, cleanup := newAuthServer(t, testDevKey)
		defer cleanup()

		client := healthpb.NewHealthClient(conn)
		ctx := metadata.NewOutgoingContext(context.Background(), authMD(testDevKey))
		cctx, cancel := context.WithTimeout(ctx, dialWait)
		defer cancel()
		watch, err := client.Watch(cctx, &healthpb.HealthCheckRequest{})
		if err != nil {
			t.Fatalf("Watch with valid key: %v", err)
		}
		if _, err := watch.Recv(); err != nil {
			t.Fatalf("Recv on authorized stream: %v", err)
		}
	})
}

// readFileSelf возвращает содержимое interceptor_auth.go, лежащего в той же
// директории, что и тест. Путь вычисляется от самого тестового файла —
// работает независимо от рабочей директории запуска.
func readFileSelf(t *testing.T) (string, error) {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		return "", fmt.Errorf("runtime.Caller: не удалось получить путь к файлу")
	}
	dir := filepath.Dir(thisFile)
	src, err := os.ReadFile(filepath.Join(dir, "interceptor_auth.go")) //nolint:gosec // контролируемый путь
	if err != nil {
		return "", err
	}
	return string(src), nil
}

// TestAuth_ConstantTimeComparison: гарантия реализации — сравнение идёт через
// crypto/subtle. Проверяем исходный файл текстуально: это тест контракта
// «не использовать == для секрета», а не поведения по времени.
func TestAuth_ConstantTimeComparison(t *testing.T) {
	src, err := readFileSelf(t)
	if err != nil {
		t.Skipf("cannot read source: %v", err)
	}
	if !strings.Contains(src, "subtle.ConstantTimeCompare") {
		t.Fatal("auth must compare keys via subtle.ConstantTimeCompare")
	}
}

// TestNewAuthenticator_FailClosed: конструктор обязан отвергать пустой ключ
// и ключ без префикса — сервер с таким конфигом не должен стартовать.
func TestNewAuthenticator_FailClosed(t *testing.T) {
	cases := []struct {
		name string
		key  string
	}{
		{"empty", ""},
		{"whitespace_only", "   "},
		{"no_epk_prefix", "raw-key-without-prefix"},
		{"prefix_only", "epk-"},
		{"prefix_only_spaces", "epk-  "},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewAuthenticator(tc.key); err == nil {
				t.Fatalf("expected error for dev_key %q, got nil", tc.key)
			}
		})
	}
}

// TestAuth_NilAuthenticatorZeroValue: нулевое значение Authenticator не должно
// пропускать трафик — fail-closed по умолчанию.
func TestAuth_NilAuthenticatorZeroValue(t *testing.T) {
	a := &Authenticator{}
	if err := a.authorize(authContextWithMD(t, authMD(testDevKey))); err == nil {
		t.Fatal("zero-value Authenticator must reject all requests")
	}
}

// authContextWithMD — входящий контекст с метадатой, как его формирует сервер.
func authContextWithMD(t *testing.T, md metadata.MD) context.Context {
	t.Helper()
	return metadata.NewIncomingContext(context.Background(), md)
}

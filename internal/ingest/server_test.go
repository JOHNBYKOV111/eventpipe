package ingest_test

import (
	"context"
	"encoding/hex"
	"net"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/johnbykov1989/eventpipe/internal/eventpipev1"
	"github.com/johnbykov1989/eventpipe/internal/ingest"
)

const bufSize = 1 << 20

// startServer поднимает сервер на bufconn и возвращает клиентский коннект.
func startServer(t *testing.T) *grpc.ClientConn {
	t.Helper()

	lis := bufconn.Listen(bufSize)
	srv := ingest.NewGRPCServer()
	ingest.New().Register(srv)

	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	dialer := func(ctx context.Context, _ string) (net.Conn, error) {
		return lis.DialContext(ctx)
	}
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestHealthCheck(t *testing.T) {
	t.Parallel()

	conn := startServer(t)
	client := eventpipev1.NewEventPipeClient(conn)

	resp, err := client.Health(context.Background(), &eventpipev1.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("Health: %v", err)
	}
	if resp.GetStatus() != eventpipev1.HealthCheckResponse_SERVING {
		t.Fatalf("статус = %v, хотим SERVING", resp.GetStatus())
	}
}

func TestRequestIDEchoAndGenerate(t *testing.T) {
	t.Parallel()

	conn := startServer(t)
	client := eventpipev1.NewEventPipeClient(conn)

	// Клиент прислал свой request-id — сервер обязан вернуть его же.
	md := metadata.Pairs(ingest.RequestIDMetadataKey, "my-rid-123")
	ctx := metadata.NewOutgoingContext(context.Background(), md)

	var hdr metadata.MD
	resp, err := client.Health(ctx, &eventpipev1.HealthCheckRequest{}, grpc.Header(&hdr))
	if err != nil {
		t.Fatalf("Health с request-id: %v", err)
	}
	if resp.GetStatus() != eventpipev1.HealthCheckResponse_SERVING {
		t.Fatalf("статус = %v, хотим SERVING", resp.GetStatus())
	}
	got := hdr.Get(ingest.RequestIDMetadataKey)
	if len(got) != 1 || got[0] != "my-rid-123" {
		t.Fatalf("request-id в ответе = %v, хотим [my-rid-123]", got)
	}

	// Клиент не прислал — сервер генерирует непустой.
	var hdr2 metadata.MD
	_, err = client.Health(context.Background(), &eventpipev1.HealthCheckRequest{}, grpc.Header(&hdr2))
	if err != nil {
		t.Fatalf("Health без request-id: %v", err)
	}
	got2 := hdr2.Get(ingest.RequestIDMetadataKey)
	if len(got2) != 1 || got2[0] == "" || got2[0] == "my-rid-123" {
		t.Fatalf("сгенерированный request-id = %v, хотим один непустой новый", got2)
	}
	assertHexID(t, got2[0])
}

// assertHexID проверяет формат сгенерированного request-id: 32 символа hex.
func assertHexID(t *testing.T, rid string) {
	t.Helper()

	if len(rid) != 32 {
		t.Fatalf("длина сгенерированного request-id = %d, хотим 32", len(rid))
	}
	if _, err := hex.DecodeString(rid); err != nil {
		t.Fatalf("сгенерированный request-id %q — не валидный hex: %v", rid, err)
	}
}

func TestRecoverInterceptor(t *testing.T) {
	t.Parallel()

	panicHandler := func(context.Context, any) (any, error) {
		panic("boom")
	}
	_, err := ingest.RecoverUnaryInterceptor(
		context.Background(), nil, nil, panicHandler,
	)
	if err == nil {
		t.Fatal("паника должна превращаться в ошибку")
	}
	if status.Code(err) != codes.Internal {
		t.Fatalf("код = %v, хотим Internal", status.Code(err))
	}
}

func TestRequestIDFromContext(t *testing.T) {
	t.Parallel()

	if got := ingest.RequestIDFromContext(context.Background()); got != "" {
		t.Fatalf("пустой контекст: получили %q, хотим пусто", got)
	}
}

// interceptorProbe вызывает unary-интерсептор и возвращает контекст,
// который тот передал в handler, и request-id, извлечённый из него:
// так проверяем полный round-trip «положил в контекст → достал»
// без доступа к приватам пакета.
func interceptorProbe(t *testing.T, ctx context.Context) (context.Context, string) {
	t.Helper()

	var gotCtx context.Context
	_, _ = ingest.RequestIDUnaryInterceptor(
		ctx,
		nil,
		&grpc.UnaryServerInfo{FullMethod: "/test"},
		func(c context.Context, _ any) (any, error) {
			gotCtx = c
			return nil, nil
		},
	)
	return gotCtx, ingest.RequestIDFromContext(gotCtx)
}

func TestRequestIDContextRoundTrip(t *testing.T) {
	t.Parallel()

	// Клиент прислал id — интерсептор кладёт его в контекст, и оттуда
	// достаётся ровно то же значение.
	incoming := metadata.NewIncomingContext(context.Background(),
		metadata.Pairs(ingest.RequestIDMetadataKey, "ctx-rid-42"))
	gotCtx, rid := interceptorProbe(t, incoming)
	if gotCtx == nil {
		t.Fatal("интерсептор не передал контекст в handler")
	}
	if rid != "ctx-rid-42" {
		t.Fatalf("RequestIDFromContext = %q, хотим %q", rid, "ctx-rid-42")
	}

	// Без присланного id: генерируется новый, тоже доступен из контекста.
	gotCtx2, rid2 := interceptorProbe(t, context.Background())
	if rid2 == "" || rid2 == "ctx-rid-42" {
		t.Fatalf("сгенерированный request-id = %q, хотим новый непустой", rid2)
	}
	assertHexID(t, rid2)
	if ingest.RequestIDFromContext(gotCtx2) != rid2 {
		t.Fatal("id из контекста не совпал с выданным интерсептором")
	}

	// Два сгенерированных подряд — разные.
	_, rid3 := interceptorProbe(t, context.Background())
	if rid3 == rid2 {
		t.Fatalf("два сгенерированных id совпали: %s", rid2)
	}
}

// fakeStream — минимальная заглушка grpc.ServerStream для юнит-тестов
// стримовых интерсепторов: реализуем только то, что они реально зовут.
type fakeStream struct {
	grpc.ServerStream // встраиваем интерфейс: нереализованные методы не вызываются
	ctx               context.Context
	hdr               metadata.MD
}

func (s *fakeStream) Context() context.Context       { return s.ctx }
func (s *fakeStream) SetHeader(md metadata.MD) error { s.hdr = md; return nil }

func TestRecoverStreamInterceptor(t *testing.T) {
	t.Parallel()

	panicHandler := func(any, grpc.ServerStream) error {
		panic("boom")
	}
	err := ingest.RecoverStreamInterceptor(nil, &fakeStream{ctx: context.Background()}, nil, panicHandler)
	if err == nil {
		t.Fatal("паника в стриме должна превращаться в ошибку")
	}
	if status.Code(err) != codes.Internal {
		t.Fatalf("код = %v, хотим Internal", status.Code(err))
	}
}

func TestRequestIDStreamInterceptor(t *testing.T) {
	t.Parallel()

	// С присланным request-id (входящая метадата — как на реальном сервере):
	// должен вернуться тот же.
	incoming := metadata.NewIncomingContext(context.Background(),
		metadata.Pairs(ingest.RequestIDMetadataKey, "stream-rid-1"))
	fs := &fakeStream{ctx: incoming}
	err := ingest.RequestIDStreamInterceptor(nil, fs, nil,
		func(any, grpc.ServerStream) error { return nil })
	if err != nil {
		t.Fatalf("RequestIDStreamInterceptor: %v", err)
	}
	got := fs.hdr.Get(ingest.RequestIDMetadataKey)
	if len(got) != 1 || got[0] != "stream-rid-1" {
		t.Fatalf("request-id в заголовке = %v, хотим [stream-rid-1]", got)
	}

	// Без присланного: должен сгенерироваться непустой новый.
	fs2 := &fakeStream{ctx: context.Background()}
	if err := ingest.RequestIDStreamInterceptor(nil, fs2, nil,
		func(any, grpc.ServerStream) error { return nil }); err != nil {
		t.Fatalf("RequestIDStreamInterceptor без метадаты: %v", err)
	}
	got2 := fs2.hdr.Get(ingest.RequestIDMetadataKey)
	if len(got2) != 1 || got2[0] == "" {
		t.Fatalf("сгенерированный request-id = %v, хотим один непустой", got2)
	}
	assertHexID(t, got2[0])
}

func TestRequestIDTooLongRejected(t *testing.T) {
	t.Parallel()

	conn := startServer(t)
	client := eventpipev1.NewEventPipeClient(conn)

	// Ровно 128 байт — валидно, сервер возвращает эхо.
	exactlyMax := strings.Repeat("a", 128)
	hdr1 := echoRequestID(t, client, exactlyMax)
	if hdr1 != exactlyMax {
		t.Fatalf("request-id 128 байт = %q, хотим эхо", hdr1)
	}

	// 129 байт — сервер обязан сгенерировать свой.
	tooLong := strings.Repeat("a", 129)
	hdr2 := echoRequestID(t, client, tooLong)
	if hdr2 == tooLong || hdr2 == "" {
		t.Fatalf("request-id 129 байт = %q, хотим новый сгенерированный", hdr2)
	}
	assertHexID(t, hdr2)
}

// echoRequestID шлёт Health с указанным request-id и возвращает то,
// что сервер положил в заголовок ответа.
func echoRequestID(t *testing.T, client eventpipev1.EventPipeClient, rid string) string {
	t.Helper()

	md := metadata.NewOutgoingContext(context.Background(),
		metadata.Pairs(ingest.RequestIDMetadataKey, rid))
	var hdr metadata.MD
	resp, err := client.Health(md, &eventpipev1.HealthCheckRequest{}, grpc.Header(&hdr))
	if err != nil {
		t.Fatalf("Health: %v", err)
	}
	if resp.GetStatus() != eventpipev1.HealthCheckResponse_SERVING {
		t.Fatalf("статус = %v, хотим SERVING", resp.GetStatus())
	}
	got := hdr.Get(ingest.RequestIDMetadataKey)
	if len(got) != 1 {
		t.Fatalf("request-id в ответе = %v, хотим ровно одно значение", got)
	}
	return got[0]
}

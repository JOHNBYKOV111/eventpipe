package ingest_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/johnbykov1989/eventpipe/internal/config"
	eventpipev1 "github.com/johnbykov1989/eventpipe/internal/eventpipev1"
	"github.com/johnbykov1989/eventpipe/internal/ingest"
	"github.com/johnbykov1989/eventpipe/internal/produce"
	"github.com/johnbykov1989/eventpipe/testkit"
)

// startIngestWithKafka поднимает ingestd целиком против реального Kafka:
// реальный продюсер (П4), реальный gRPC-сервер с interceptors П2/П3 на
// реальном порту, реальный клиент grpc-go. Cleanup закрывает всё в порядке
// LIFO: клиент → сервер → продюсер.
func startIngestWithKafka(t *testing.T) (eventpipev1.EventPipeClient, string, func()) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	brokers := testkit.KafkaBrokers(t)

	// Изолированный run-ID топик, чистка за собой (правила 3/6).
	topic := "ep-grpc-" + testkit.RunID(t)
	testkit.CreateTopic(ctx, t, brokers, topic, 1)

	prod, err := produce.NewProducer(testCfg(brokers, topic))
	require.NoError(t, err, "конфигурация продюсера")

	srv := ingest.NewGRPCServer()
	server := ingest.NewWithProducer(prod)
	server.Register(srv)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	go func() { _ = srv.Serve(lis) }()

	conn, err := grpc.NewClient(lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	client := eventpipev1.NewEventPipeClient(conn)

	// Ждём готовности: Health отвечает — значит, сервер слушает.
	require.NoError(t, testkit.Poll(ctx, t, 15*time.Second, func() bool {
		hctx, hcancel := context.WithTimeout(ctx, 2*time.Second)
		defer hcancel()
		_, err := client.Health(hctx, &eventpipev1.HealthCheckRequest{})
		return err == nil
	}), "gRPC-сервер не поднялся")

	return client, topic, func() {
		_ = conn.Close()
		srv.GracefulStop()
		prod.Close()
	}
}

// testCfg — производственный профиль продюсера против тестового кластера.
func testCfg(brokers []string, topic string) config.Kafka {
	return config.Kafka{
		Brokers:    brokers,
		Topic:      topic,
		Partitions: 1,
		GroupID:    "eventpipe-ingest-test",
		Producer: config.Producer{
			MaxBufferedRecords: 10000,
			Acks:               "all",
			Idempotent:         true,
		},
	}
}

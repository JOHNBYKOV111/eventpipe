package eventpipe_test

import (
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/johnbykov1989/eventpipe/internal/config"
)

func TestArchitectureDocMatchesDefaults(t *testing.T) {
	t.Parallel()

	data, err := os.ReadFile("eventpipe-architecture.txt")
	if err != nil {
		t.Fatalf("read doc: %v", err)
	}
	doc := string(data)

	cfg := config.Default()

	required := []string{
		"50051",
		"9090",
		"events",
		"events.dlq",
		"eventpipe-consumer",
		"6 партиций",
		"HW − LW",
		"осознанное решение v1",
	}

	for _, s := range required {
		if !strings.Contains(doc, s) {
			t.Errorf("в eventpipe-architecture.txt нет %q", s)
		}
	}

	if !strings.Contains(doc, strconv.Itoa(cfg.GRPCPort)) {
		t.Errorf("grpc_port в схеме расходится с дефолтом (%d)", cfg.GRPCPort)
	}
	if !strings.Contains(doc, strconv.Itoa(cfg.MetricsPort)) {
		t.Errorf("metrics_port в схеме расходится с дефолтом (%d)", cfg.MetricsPort)
	}
	if !strings.Contains(doc, cfg.Kafka.Topic) {
		t.Errorf("kafka.topic в схеме расходится с дефолтом (%s)", cfg.Kafka.Topic)
	}
}

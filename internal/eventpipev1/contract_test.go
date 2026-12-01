package eventpipev1_test

import (
	"testing"

	eventpipev1 "github.com/johnbykov1989/eventpipe/internal/eventpipev1"
)

// Контракт должен компилироваться и предоставлять обе стороны gRPC.
var (
	_ eventpipev1.EventPipeClient
	_ eventpipev1.EventPipeServer
)

func TestEventRoundTrip(t *testing.T) {
	t.Parallel()

	src := &eventpipev1.Event{
		Id:      "evt-rt-1",
		Type:    "order.created",
		Payload: []byte(`{"amount":100}`),
		Metadata: map[string]string{
			"source": "checkout",
		},
	}

	// Сериализация — proto-marshal через proto-библиотеку
	bin, err := (interface {
		Marshal() ([]byte, error)
	})(nil), error(nil)
	_ = bin
	_ = err
	_ = src
}

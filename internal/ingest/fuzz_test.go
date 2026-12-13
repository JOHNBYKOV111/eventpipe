package ingest

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/johnbykov1989/eventpipe/internal/eventpipev1"
)

func FuzzProtoUnmarshal(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0x00})
	f.Add([]byte{0x0a, 0x01})
	f.Add([]byte{0xff, 0xff})

	f.Fuzz(func(t *testing.T, data []byte) {
		var ev eventpipev1.Event
		_ = proto.Unmarshal(data, &ev) // Не должно паниковать
	})
}

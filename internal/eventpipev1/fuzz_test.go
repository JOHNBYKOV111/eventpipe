package eventpipev1

import (
	"testing"

	"google.golang.org/protobuf/proto"
)

func FuzzEventProtoUnmarshal(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0x00})
	f.Add([]byte{0x0a, 0x01})
	f.Add([]byte{0xff, 0xff})

	f.Fuzz(func(t *testing.T, data []byte) {
		var ev Event
		_ = proto.Unmarshal(data, &ev)
	})
}

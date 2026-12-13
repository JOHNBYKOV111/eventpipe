package consume

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

func FuzzDecodeConsumedEvent(f *testing.F) {
	f.Add([]byte(`{"id":"e1","type":"user.created","payload":{"a":1}}`))
	f.Add([]byte(`{"id":"e2","type":"t","payload":null}`))
	f.Add([]byte(`{"id":"","type":"t","payload":{}}`))
	f.Add([]byte(`{`))
	f.Add([]byte(``))
	f.Add([]byte{0xff, 0xfe, 0xfd})

	f.Fuzz(func(t *testing.T, data []byte) {
		rec := &kgo.Record{Value: data}
		_, _ = decodeRecord(rec) // decodeRecord не должен паниковать
	})
}

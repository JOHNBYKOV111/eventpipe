package produce

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

func FuzzPartitionKey(f *testing.F) {
	f.Add("source1")
	f.Add("")
	f.Add("源")
	f.Add("source\x00")

	f.Fuzz(func(t *testing.T, source string) {
		rec := &kgo.Record{Key: []byte(source)}
		p := SourcePartitioner()
		_ = p.Partition("test", 6, rec) // Не должно паниковать
	})
}

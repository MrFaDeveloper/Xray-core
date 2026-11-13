package buf_test

import (
	"sync/atomic"
	"testing"

	. "github.com/xtls/xray-core/common/buf"
)

func BenchmarkWriteCoalesced64K(b *testing.B) {
	var capacity atomic.Int64
	write := func(p []byte) error { capacity.Store(int64(cap(p))); return nil }
	b.SetBytes(64 << 10)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			mb := make(MultiBuffer, (64<<10)/Size)
			for i := range mb {
				mb[i] = New()
				mb[i].Extend(Size)
			}
			if err := WriteCoalesced(mb, write); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.ReportMetric(float64(capacity.Load()), "scratch_B")
}

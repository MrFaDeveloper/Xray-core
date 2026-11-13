package splithttp

import (
	"fmt"
	"testing"
)

// Exercise the server packet-up hot path: a POST body is consumed in small
// reads by the VLESS decoder. Queue/channel creation is outside the timed loop.
func BenchmarkUploadQueueOrdered(b *testing.B) {
	for _, size := range []int{64 << 10, 1 << 20} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			q := NewUploadQueue(10)
			payload := make([]byte, size)
			read := make([]byte, 8192)
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := q.Push(Packet{Seq: uint64(i), Payload: payload}); err != nil {
					b.Fatal(err)
				}
				for remaining := size; remaining > 0; {
					n, err := q.Read(read)
					if err != nil || n == 0 {
						b.Fatalf("read=%d err=%v", n, err)
					}
					remaining -= n
				}
			}
		})
	}
}

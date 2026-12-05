package splithttp

import (
	"runtime"
	"testing"
	"weak"
)

func BenchmarkCompletedXHTTPRetention(b *testing.B) {
	refs := make([]weak.Pointer[httpSession], b.N)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	b.ResetTimer()
	for i := range refs {
		refs[i] = completedSession(b)
	}
	b.StopTimer()
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&after)
	retained := 0
	for _, ref := range refs {
		if ref.Value() != nil {
			retained++
		}
	}
	b.ReportMetric(float64(retained), "retained-sessions")
	b.ReportMetric(float64(int64(after.HeapAlloc)-int64(before.HeapAlloc)), "live-heap-delta-B")
}

//go:build !race

package splithttp

import (
	"bytes"
	"net/http/httptest"
	"runtime"
	"runtime/debug"
	"testing"
)

// The race runtime deliberately drops sync.Pool entries; this allocation
// budget is valid only without that instrumentation. Lifecycle/race tests
// in hub_ownership_test.go and upload_queue_lifecycle_test.go still run.
func TestPacketUpInvalidSeqReturnsLargeBodyWithoutRepeatedAllocation(t *testing.T) {
	// A controlled allocation budget catches the original missing return on
	// invalid Seq without assuming that a particular sync.Pool.Get reuses an
	// object. Disable GC/per-P migration only for this short serial test.
	oldProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(oldProcs)
	oldGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(oldGC)
	h, _ := ownershipHandler(t)
	body := make([]byte, 65536)
	run := func() {
		recorder := httptest.NewRecorder()
		h.ServeHTTP(recorder, ownershipRequest("POST", "bad", bytes.NewReader(body)))
		if recorder.Code != 500 {
			t.Fatalf("fixture did not reach invalid Seq: %d", recorder.Code)
		}
	}
	run()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < 128; i++ {
		run()
	}
	runtime.ReadMemStats(&after)
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 2<<20 {
		t.Fatalf("invalid Seq allocated %d bytes for 128 requests; pooled bodies were not returned", allocated)
	}
}

func TestPayloadOwnerReuseDoesNotAllocateSliceHeaders(t *testing.T) {
	oldProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(oldProcs)
	oldGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(oldGC)
	allocations := testing.AllocsPerRun(1000, func() {
		owner := getPayloadBuffer(65536)
		owner.data[0] = 1
		putPayloadBuffer(owner)
	})
	if allocations != 0 {
		t.Fatalf("steady payload owner reuse allocates %g objects per cycle", allocations)
	}
}

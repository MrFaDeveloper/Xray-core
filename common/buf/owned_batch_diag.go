//go:build ownedbatchdiag

package buf

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"
)

// ownedBatchDiagnostics records metadata only. It never reads Buffer.Bytes().
var ownedBatchDiagnostics = struct {
	sync.Mutex
	reads    [5]uint64
	out      map[*Buffer]time.Time
	current  int
	peak     int
	peakN    int
	dwell    [6]uint64
	dwellMax int64
}{out: make(map[*Buffer]time.Time)}

func trackOwnedBatchRead(b *Buffer, n, retainedBytes int) {
	d := &ownedBatchDiagnostics
	d.Lock()
	defer d.Unlock()
	switch {
	case n < Size:
		d.reads[0]++
	case n < 2*Size:
		d.reads[1]++
	case n < 32*1024:
		d.reads[2]++
	case n < 48*1024:
		d.reads[3]++
	default:
		d.reads[4]++
	}
	d.out[b] = time.Now()
	d.current += retainedBytes
	if d.current > d.peak {
		d.peak = d.current
	}
	if len(d.out) > d.peakN {
		d.peakN = len(d.out)
	}
}

func trackOwnedBatchRelease(b *Buffer) {
	d := &ownedBatchDiagnostics
	d.Lock()
	defer d.Unlock()
	started, ok := d.out[b]
	if !ok {
		return
	}
	delete(d.out, b)
	d.current -= MaxBatchReadSize
	dwell := time.Since(started).Nanoseconds()
	if dwell > d.dwellMax {
		d.dwellMax = dwell
	}
	limits := [...]time.Duration{time.Millisecond, 10 * time.Millisecond, 50 * time.Millisecond, 250 * time.Millisecond, time.Second}
	for i, limit := range limits {
		if dwell <= limit.Nanoseconds() {
			d.dwell[i]++
			return
		}
	}
	d.dwell[5]++
}

type ownedBatchDiagnosticSnapshot struct {
	DebugProbe         bool      `json:"debug_probe"`
	SizeBuckets        [5]uint64 `json:"read_size_buckets_bytes_lt8k_8to16k_16to32k_32to48k_48to64k"`
	CurrentBytes       int       `json:"current_retained_bytes"`
	PeakBytes          int       `json:"peak_retained_bytes"`
	CurrentBuffers     int       `json:"current_retained_buffers"`
	PeakBuffers        int       `json:"peak_retained_buffers"`
	OutstandingBuffers int       `json:"outstanding_buffers"`
	ReleaseDwellCounts [6]uint64 `json:"release_dwell_counts_ns_le_1ms_10ms_50ms_250ms_1s_gt1s"`
	ReleaseDwellMaxNS  int64     `json:"release_dwell_max_ns"`
}

func ownedBatchDiagnosticSnapshotNow() ownedBatchDiagnosticSnapshot {
	d := &ownedBatchDiagnostics
	d.Lock()
	defer d.Unlock()
	return ownedBatchDiagnosticSnapshot{
		DebugProbe: true, SizeBuckets: d.reads,
		CurrentBytes: d.current, PeakBytes: d.peak,
		CurrentBuffers: len(d.out), PeakBuffers: d.peakN,
		OutstandingBuffers: len(d.out), ReleaseDwellCounts: d.dwell,
		ReleaseDwellMaxNS: d.dwellMax,
	}
}

// PrintOwnedBatchDiagnostics emits one bounded JSONL summary after server shutdown.
func PrintOwnedBatchDiagnostics() {
	snapshot := ownedBatchDiagnosticSnapshotNow()
	data, err := json.Marshal(snapshot)
	if err != nil {
		fmt.Fprintln(os.Stderr, "OWNED_BATCH_DIAG marshal_error")
		return
	}
	fmt.Fprintf(os.Stderr, "OWNED_BATCH_DIAG %s\n", data)
}

func resetOwnedBatchDiagnosticsForTest() {
	d := &ownedBatchDiagnostics
	d.Lock()
	defer d.Unlock()
	d.reads = [5]uint64{}
	d.out = make(map[*Buffer]time.Time)
	d.current, d.peak, d.peakN = 0, 0, 0
	d.dwell = [6]uint64{}
	d.dwellMax = 0
}

//go:build ownedbatchdiag

package buf

import (
	"bytes"
	"testing"
)

func TestOwnedBatchDiagnosticsSizeBucketsAndRelease(t *testing.T) {
	resetOwnedBatchDiagnosticsForTest()
	var held []*Buffer
	for _, size := range []int{16 * 1024, 32 * 1024, 64 * 1024} {
		mb, err := readOwnedBatch(bytes.NewReader(bytes.Repeat([]byte{0x5a}, size)))
		if err != nil || len(mb) != 1 || int(mb.Len()) != size {
			t.Fatalf("read %d: buffers=%d bytes=%d err=%v", size, len(mb), mb.Len(), err)
		}
		held = append(held, mb[0])
	}
	for _, b := range held {
		b.Release()
	}

	snapshot := ownedBatchDiagnosticSnapshotNow()
	if snapshot.SizeBuckets[2] != 1 || snapshot.SizeBuckets[3] != 1 || snapshot.SizeBuckets[4] != 1 {
		t.Fatalf("unexpected size buckets: %v", snapshot.SizeBuckets)
	}
	if snapshot.CurrentBytes != 0 || snapshot.CurrentBuffers != 0 || snapshot.OutstandingBuffers != 0 {
		t.Fatalf("released buffers remain outstanding: %+v", snapshot)
	}
	if snapshot.PeakBytes != 3*MaxBatchReadSize || snapshot.PeakBuffers != 3 {
		t.Fatalf("unexpected retention peaks: bytes=%d buffers=%d", snapshot.PeakBytes, snapshot.PeakBuffers)
	}
}

func TestOwnedBatchDiagnosticsDoesNotDoubleRelease(t *testing.T) {
	resetOwnedBatchDiagnosticsForTest()
	mb, err := readOwnedBatch(bytes.NewReader(bytes.Repeat([]byte{0x33}, 16*1024)))
	if err != nil || len(mb) != 1 {
		t.Fatalf("read: buffers=%d err=%v", len(mb), err)
	}
	buffer := mb[0]
	buffer.Release()
	buffer.Release()
	if got := ownedBatchDiagnosticSnapshotNow(); got.CurrentBytes != 0 || got.OutstandingBuffers != 0 {
		t.Fatalf("double release changed accounting: %+v", got)
	}
	next, err := readOwnedBatch(bytes.NewReader([]byte("next")))
	if err != nil {
		t.Fatalf("subsequent read: %v", err)
	}
	ReleaseMulti(next)
}

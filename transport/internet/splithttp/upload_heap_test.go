package splithttp

import (
	"container/heap"
	"testing"
)

func TestUploadHeapMatchesContainerOrderingAndReleasesSlots(t *testing.T) {
	seqs := []uint64{5, 3, 3, 2, 4, 3, 2, 4, 5, 2}
	var got uploadHeap
	var want referencePacketHeap
	for i, seq := range seqs {
		p := Packet{Seq: seq, Payload: []byte{byte(i + 1)}, pooled: []byte{byte(i + 1)}}
		got.push(p)
		heap.Push(&want, p)
	}

	backing := got[:cap(got)]
	for len(got) > 0 {
		last := len(got) - 1
		actual := got.pop()
		expected := heap.Pop(&want).(Packet)
		if actual.Seq != expected.Seq || actual.Payload[0] != expected.Payload[0] {
			t.Fatalf("pop got seq=%d payload=%d, want seq=%d payload=%d", actual.Seq, actual.Payload[0], expected.Seq, expected.Payload[0])
		}
		cleared := backing[last]
		if cleared.Reader != nil || cleared.Payload != nil || cleared.Seq != 0 || cleared.pooled != nil {
			t.Fatalf("popped heap slot %d still retains packet references", last)
		}
	}
}

type referencePacketHeap []Packet

func (h referencePacketHeap) Len() int           { return len(h) }
func (h referencePacketHeap) Less(i, j int) bool { return h[i].Seq < h[j].Seq }
func (h referencePacketHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *referencePacketHeap) Push(x any)        { *h = append(*h, x.(Packet)) }
func (h *referencePacketHeap) Pop() any {
	old := *h
	n := len(old)
	p := old[n-1]
	old[n-1] = Packet{}
	*h = old[:n-1]
	return p
}

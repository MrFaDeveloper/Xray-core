package splithttp

// upload_queue is a specialized priorityqueue + channel to reorder generic
// packets by a sequence number

import (
	"io"
	"sync"
	"sync/atomic"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/signal/done"
)

type Packet struct {
	Reader  *httpServerConn
	Payload []byte
	Seq     uint64

	// pooled is the getPayloadBuffer buffer backing Payload (if any); it is
	// returned to the pool once Payload has been fully consumed.
	pooled []byte
}

type uploadQueue struct {
	reader        atomic.Pointer[httpServerConn]
	pushedPackets chan Packet
	heap          uploadHeap
	pending       Packet
	hasPending    bool
	nextSeq       uint64
	maxPackets    int
	closed        *done.Instance
}

func NewUploadQueue(maxPackets int) *uploadQueue {
	return &uploadQueue{
		pushedPackets: make(chan Packet, maxPackets),
		heap:          uploadHeap{},
		nextSeq:       0,
		closed:        done.New(),
		maxPackets:    maxPackets,
	}
}

func (h *uploadQueue) Push(p Packet) error {
	if h.reader.Load() != nil || (p.Reader != nil && !h.reader.CompareAndSwap(nil, p.Reader)) {
		putPayloadBuffer(p.pooled)
		return errors.New("h.reader already exists")
	}
	select {
	case h.pushedPackets <- p:
		// The queue owns p.pooled after the send, even if Push reports closure.
		if h.closed.Done() {
			return errors.New("packet queue closed")
		}
		return nil
	case <-h.closed.Wait():
		putPayloadBuffer(p.pooled)
		return errors.New("packet queue closed")
	}
}

func (h *uploadQueue) Close() error {
	h.closed.Close()
	if reader := h.reader.Load(); reader != nil {
		return reader.Close()
	}
	return nil
}

func (h *uploadQueue) Read(b []byte) (int, error) {
	if reader := h.reader.Load(); reader != nil {
		return reader.Read(b)
	}

	if h.closed.Done() {
		return 0, io.EOF
	}

	if len(b) == 0 {
		return 0, nil
	}

	for {
		// Ordered POST bodies are normally consumed across many small reads.
		// Keep their remaining bytes here instead of boxing the same Packet
		// into container/heap twice on every partial read.
		if h.hasPending {
			n := copy(b, h.pending.Payload)
			h.pending.Payload = h.pending.Payload[n:]
			if len(h.pending.Payload) == 0 {
				h.nextSeq = h.pending.Seq + 1
				if h.pending.pooled != nil {
					putPayloadBuffer(h.pending.pooled)
				}
				h.pending = Packet{}
				h.hasPending = false
			}
			if n != 0 {
				return n, nil
			}
		}
		if len(h.heap) != 0 && h.heap[0].Seq <= h.nextSeq {
			p := h.heap.pop()
			if p.Seq == h.nextSeq {
				h.pending, h.hasPending = p, true
			} else if p.pooled != nil {
				putPayloadBuffer(p.pooled)
			}
			continue
		}
		// The original implementation checked the bound after popping the
		// smallest packet. Preserve that extra slot while awaiting a gap.
		if len(h.heap) > h.maxPackets+1 {
			return 0, errors.New("packet queue is too large")
		}
		select {
		case p := <-h.pushedPackets:
			if p.Reader != nil {
				return p.Reader.Read(b)
			}
			if p.Seq == h.nextSeq {
				h.pending, h.hasPending = p, true
			} else if p.Seq > h.nextSeq {
				h.heap.push(p)
			} else if p.pooled != nil {
				putPayloadBuffer(p.pooled)
			}
		case <-h.closed.Wait():
			return 0, io.EOF
		}
	}
}

// uploadHeap preserves container/heap's ordering for packets with equal Seq.
type uploadHeap []Packet

func (h *uploadHeap) push(p Packet) {
	packets := append(*h, p)
	child := len(packets) - 1
	for child > 0 {
		parent := (child - 1) / 2
		if packets[parent].Seq <= p.Seq {
			break
		}
		packets[child] = packets[parent]
		child = parent
	}
	packets[child] = p
	*h = packets
}

func (h *uploadHeap) pop() Packet {
	packets := *h
	root := packets[0]
	last := len(packets) - 1
	replacement := packets[last]
	parent := 0
	for parent < last/2 {
		child := 2*parent + 1
		if right := child + 1; right < last && packets[right].Seq < packets[child].Seq {
			child = right
		}
		if replacement.Seq <= packets[child].Seq {
			break
		}
		packets[parent] = packets[child]
		parent = child
	}
	packets[parent] = replacement
	packets[last] = Packet{}
	*h = packets[:last]
	return root
}

// Payload buffers for packet-up POST bodies, pooled by power-of-two size
// class so that a steady upload does not allocate (and later garbage
// collect) one fresh buffer of up to scMaxEachPostBytes per request.
const (
	minPayloadClass = 12 // 4 KiB
	maxPayloadClass = 23 // 8 MiB
)

var payloadPools [maxPayloadClass + 1]sync.Pool

func payloadClass(n int) int {
	c := minPayloadClass
	for c <= maxPayloadClass && 1<<c < n {
		c++
	}
	return c
}

func getPayloadBuffer(n int) []byte {
	c := payloadClass(n)
	if c > maxPayloadClass {
		return make([]byte, n)
	}
	if p, ok := payloadPools[c].Get().(*[]byte); ok {
		return (*p)[:n]
	}
	return make([]byte, n, 1<<c)
}

// putPayloadBuffer returns a buffer obtained from getPayloadBuffer; buffers
// of any other capacity are left to the garbage collector.
func putPayloadBuffer(b []byte) {
	c := cap(b)
	if c < 1<<minPayloadClass || c > 1<<maxPayloadClass || c&(c-1) != 0 {
		return
	}
	b = b[:c]
	payloadPools[payloadClass(c)].Put(&b)
}

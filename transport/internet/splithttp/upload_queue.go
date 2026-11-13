package splithttp

// upload_queue is a specialized priorityqueue + channel to reorder generic
// packets by a sequence number

import (
	"container/heap"
	"io"
	"sync"
	"sync/atomic"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/signal/done"
)

type Packet struct {
	Reader  *httpServerConn
	Payload []byte
	Seq     uint64

	// pooled owns the backing storage, independently of the unread sub-slice.
	// The same owner returns to the pool after consumption or cancellation.
	pooled *payloadBuffer
}

type uploadQueue struct {
	// Push holds the shared gate until ownership has been transferred or
	// rejected. Close signals cancellation before waiting for these senders.
	pushGate      sync.RWMutex
	readMu        sync.Mutex
	closeOnce     sync.Once
	closeErr      error
	reader        atomic.Pointer[httpServerConn]
	pushedPackets chan Packet
	heap          uploadHeap
	pending       Packet
	hasPending    bool
	packetBulk    bool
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
	h.pushGate.RLock()
	defer h.pushGate.RUnlock()
	if h.closed.Done() {
		return errors.New("packet queue closed")
	}
	if h.reader.Load() != nil || (p.Reader != nil && !h.reader.CompareAndSwap(nil, p.Reader)) {
		return errors.New("h.reader already exists")
	}
	select {
	case h.pushedPackets <- p: // no panic
		// A successful send transfers ownership even if Close races with it.
		// On an error the caller still owns p and must release its payload.
		return nil
	case <-h.closed.Wait():
		return errors.New("packet queue closed")
	}
}

func (h *uploadQueue) Close() error {
	h.closeOnce.Do(func() {
		h.closed.Close()
		h.pushGate.Lock()
		defer h.pushGate.Unlock()
		if reader := h.reader.Load(); reader != nil {
			h.closeErr = reader.Close()
		}
		// Packet reads wake on closed before this lock is taken. Stream reads
		// run outside readMu: their handler must be able to exit on Wait().
		h.readMu.Lock()
		defer h.readMu.Unlock()
		h.pending.release()
		h.hasPending = false
		for i := range h.heap {
			h.heap[i].release()
		}
		h.heap = nil
		for {
			select {
			case p := <-h.pushedPackets:
				p.release()
			default:
				return
			}
		}
	})
	return h.closeErr
}

func (h *uploadQueue) Read(b []byte) (int, error) {
	if h.closed.Done() {
		return 0, io.EOF
	}
	if reader := h.reader.Load(); reader != nil {
		return reader.Read(b)
	}
	if len(b) == 0 {
		return 0, nil
	}
	h.readMu.Lock()
	reader, err := h.nextPacket()
	if reader != nil || err != nil {
		h.readMu.Unlock()
		if reader != nil {
			return reader.Read(b)
		}
		return 0, err
	}
	n := copy(b, h.pending.Payload)
	h.consume(n)
	h.readMu.Unlock()
	return n, nil
}

// readMultiBuffer bypasses the generic 64 KiB scratch copy for packet-up.
// It copies only the current expected packet into ordinary managed Buffers;
// a short packet never waits for another POST to fill the batch. Stream-up
// returns handled=false without reading, preserving the generic adapter.
func (h *uploadQueue) readMultiBuffer() (mb buf.MultiBuffer, err error, handled bool) {
	if h.reader.Load() != nil {
		return nil, nil, false
	}
	h.readMu.Lock()
	defer h.readMu.Unlock()
	if h.reader.Load() != nil {
		return nil, nil, false
	}
	reader, err := h.nextPacket()
	if reader != nil {
		return nil, nil, false
	}
	if err != nil {
		return nil, err, true
	}
	limit := buf.Size
	if h.packetBulk {
		limit = buf.MaxBatchReadSize
	}
	n := min(len(h.pending.Payload), int(limit))
	mb = buf.MergeBytes(make(buf.MultiBuffer, 0, (n+buf.Size-1)/buf.Size), h.pending.Payload[:n])
	if h.packetBulk {
		h.packetBulk = n >= 2*buf.Size
	} else {
		h.packetBulk = n == buf.Size
	}
	h.consume(n)
	return mb, nil, true
}

// nextPacket leaves only the expected, nonempty packet in pending. The caller
// holds readMu, but must release it before doing any stream-up reader I/O.
func (h *uploadQueue) nextPacket() (*httpServerConn, error) {

	for {
		if h.closed.Done() {
			return nil, io.EOF
		}
		// Ordered POST bodies are normally consumed across many small reads.
		// Keep their remaining bytes here instead of boxing the same Packet
		// into container/heap twice on every partial read.
		if h.hasPending {
			if len(h.pending.Payload) != 0 {
				return nil, nil
			}
			h.consume(0)
		}
		if len(h.heap) != 0 && h.heap[0].Seq <= h.nextSeq {
			p := heap.Pop(&h.heap).(Packet)
			if p.Seq == h.nextSeq {
				h.pending, h.hasPending = p, true
			} else {
				p.release()
			}
			continue
		}
		// The original implementation checked the bound after popping the
		// smallest packet. Preserve that extra slot while awaiting a gap.
		if len(h.heap) > h.maxPackets+1 {
			return nil, errors.New("packet queue is too large")
		}
		select {
		case p := <-h.pushedPackets:
			if p.Reader != nil {
				return p.Reader, nil
			}
			if p.Seq == h.nextSeq {
				h.pending, h.hasPending = p, true
			} else if p.Seq > h.nextSeq {
				heap.Push(&h.heap, p)
			} else {
				p.release()
			}
		case <-h.closed.Wait():
			return nil, io.EOF
		}
	}
}

func (h *uploadQueue) consume(n int) {
	h.pending.Payload = h.pending.Payload[n:]
	if len(h.pending.Payload) == 0 {
		h.nextSeq = h.pending.Seq + 1
		h.pending.release()
		h.hasPending = false
	}
}

func (p *Packet) release() {
	if p.pooled != nil {
		putPayloadBuffer(p.pooled)
	}
	*p = Packet{}
}

// heap code directly taken from https://pkg.go.dev/container/heap
type uploadHeap []Packet

func (h uploadHeap) Len() int           { return len(h) }
func (h uploadHeap) Less(i, j int) bool { return h[i].Seq < h[j].Seq }
func (h uploadHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

func (h *uploadHeap) Push(x any) {
	// Push and Pop use pointer receivers because they modify the slice's length,
	// not just its contents.
	*h = append(*h, x.(Packet))
}

func (h *uploadHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	old[n-1] = Packet{}
	*h = old[0 : n-1]
	return x
}

// Payload buffers for packet-up POST bodies, pooled by power-of-two size
// class so that a steady upload does not allocate (and later garbage
// collect) one fresh buffer of up to scMaxEachPostBytes per request.
const (
	minPayloadClass = 12 // 4 KiB
	maxPayloadClass = 23 // 8 MiB
)

var payloadPools [maxPayloadClass + 1]sync.Pool

// Keep the slice header in the pooled owner instead of allocating a fresh
// &slice on every Put. A live Packet or HTTP handler exclusively owns it.
type payloadBuffer struct {
	data []byte
}

func payloadClass(n int) int {
	c := minPayloadClass
	for c <= maxPayloadClass && 1<<c < n {
		c++
	}
	return c
}

func getPayloadBuffer(n int) *payloadBuffer {
	c := payloadClass(n)
	if c > maxPayloadClass {
		return &payloadBuffer{data: make([]byte, n)}
	}
	if p, ok := payloadPools[c].Get().(*payloadBuffer); ok {
		p.data = p.data[:n]
		return p
	}
	return &payloadBuffer{data: make([]byte, n, 1<<c)}
}

// Unknown-length bodies historically entered these same size-class pools.
// Preserve that adoption without copying or changing accepted body sizes.
func adoptPayloadBuffer(b []byte) *payloadBuffer {
	c := cap(b)
	if c < 1<<minPayloadClass || c > 1<<maxPayloadClass || c&(c-1) != 0 {
		return nil
	}
	return &payloadBuffer{data: b}
}

func putPayloadBuffer(p *payloadBuffer) {
	if p == nil {
		return
	}
	c := cap(p.data)
	if c < 1<<minPayloadClass || c > 1<<maxPayloadClass || c&(c-1) != 0 {
		return
	}
	p.data = p.data[:c]
	payloadPools[payloadClass(c)].Put(p)
}

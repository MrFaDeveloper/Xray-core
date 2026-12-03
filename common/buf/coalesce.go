package buf

import (
	"io"
	"sync"
)

// MaxCoalesceSize bounds a single coalesced write produced by WriteCoalesced.
const MaxCoalesceSize = 256 * 1024

var coalescePool = sync.Pool{
	New: func() any {
		b := make([]byte, MaxCoalesceSize)
		return &b
	},
}

// Most batched transport reads contain at most 64 KiB. A response blocked on
// flow control should not pin a 256 KiB scratch buffer for such a write.
var smallCoalescePool = sync.Pool{
	New: func() any {
		b := make([]byte, MaxBatchReadSize)
		return &b
	},
}

// WriteCoalesced writes mb using as few calls to write as possible by copying
// consecutive buffers into one contiguous scratch slice (up to MaxCoalesceSize
// bytes per call). It releases mb. The byte stream is unchanged; only the
// number of underlying writes (and flushes / goroutine handoffs behind them)
// is reduced.
func WriteCoalesced(mb MultiBuffer, write func([]byte) error) error {
	defer ReleaseMulti(mb)
	switch len(mb) {
	case 0:
		return nil
	case 1:
		if mb[0].IsEmpty() {
			return nil
		}
		return write(mb[0].Bytes())
	}
	pool := &coalescePool
	if len(mb) <= MaxBatchReadSize/Size && mb.Len() <= MaxBatchReadSize {
		pool = &smallCoalescePool
	}
	sp := pool.Get().(*[]byte)
	defer pool.Put(sp)
	scratch := *sp
	n := 0
	for _, b := range mb {
		bs := b.Bytes()
		for len(bs) > 0 {
			if n == len(scratch) {
				if err := write(scratch[:n]); err != nil {
					return err
				}
				n = 0
			}
			c := copy(scratch[n:], bs)
			n += c
			bs = bs[c:]
		}
	}
	if n > 0 {
		return write(scratch[:n])
	}
	return nil
}

// MaxBatchReadSize bounds the data returned by a single ReadBatch call.
const MaxBatchReadSize = 64 * 1024

var batchReadPool = sync.Pool{
	New: func() any {
		b := make([]byte, MaxBatchReadSize)
		return &b
	},
}

// ReadBatch performs a single Read of up to MaxBatchReadSize bytes and returns
// the data split into pooled Buffers. Like Buffer.ReadFrom it never waits for
// more data than one Read returns, so latency is unchanged; it only lets
// stream readers hand downstream writers bigger batches.
func ReadBatch(r io.Reader) (MultiBuffer, error) {
	sp := batchReadPool.Get().(*[]byte)
	n, err := r.Read(*sp)
	var mb MultiBuffer
	if n > 0 {
		mb = MergeBytes(make(MultiBuffer, 0, (n+Size-1)/Size), (*sp)[:n])
	}
	batchReadPool.Put(sp)
	return mb, err
}

var ownedBatchReadPool = sync.Pool{
	New: func() any { return new([MaxBatchReadSize]byte) },
}

func readOwnedBatch(r io.Reader) (MultiBuffer, error) {
	backing := ownedBatchReadPool.Get().(*[MaxBatchReadSize]byte)
	n, err := r.Read(backing[:])
	if n == 0 {
		ownedBatchReadPool.Put(backing)
		return nil, err
	}
	// The recipient owns the backing array until it releases this buffer.
	// Keep the Buffer descriptor separate so a released descriptor can never
	// return an array that has already been checked out by another reader.
	b := &Buffer{v: backing[:], end: int32(n), ownership: ownedBatch}
	trackOwnedBatchRead(b, n, cap(backing[:]))
	return MultiBuffer{b}, err
}

// BatchReadState makes batched reads adaptive. While a connection is idle or
// carries little data, it reads one 8 KiB Buffer at a time exactly like
// SingleReader, so a reader blocked waiting for data pins only 8 KiB. Once a
// read fills its buffer (a bulk transfer is in progress) it switches to
// ReadBatch, and falls back as soon as a batch comes back small.
// The zero value is ready to use; it must not be used concurrently.
type BatchReadState struct {
	bulk      bool
	ownedBulk bool
}

// NewOwnedBatchReadState enables single-buffer bulk reads for consumers that
// can accept a Buffer larger than Size and retain it until Release.
func NewOwnedBatchReadState() BatchReadState {
	return BatchReadState{ownedBulk: true}
}

// bulkThreshold is the batch size below which the reader leaves bulk mode.
const bulkThreshold = 2 * Size

func (s *BatchReadState) ReadMultiBuffer(r io.Reader) (MultiBuffer, error) {
	if s.bulk {
		read := ReadBatch
		if s.ownedBulk {
			read = readOwnedBatch
		}
		mb, err := read(r)
		s.bulk = mb.Len() >= bulkThreshold
		return mb, err
	}
	b := New()
	_, err := b.ReadFrom(r)
	if b.IsEmpty() {
		b.Release()
		return nil, err
	}
	s.bulk = b.IsFull()
	return MultiBuffer{b}, err
}

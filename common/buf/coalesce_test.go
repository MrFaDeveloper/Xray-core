package buf_test

import (
	"bytes"
	"crypto/rand"
	"io"
	"testing"

	. "github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/features/stats"
	"github.com/xtls/xray-core/transport/internet/stat"
)

func makeMB(t *testing.T, sizes ...int) (MultiBuffer, []byte) {
	var mb MultiBuffer
	var all []byte
	for _, n := range sizes {
		b := New()
		p := b.Extend(int32(n))
		if _, err := rand.Read(p); err != nil {
			t.Fatal(err)
		}
		all = append(all, p...)
		mb = append(mb, b)
	}
	return mb, all
}

func TestWriteCoalesced(t *testing.T) {
	for _, sizes := range [][]int{{}, {0}, {1}, {Size}, {Size, 10, Size}, make([]int, 40)} {
		if len(sizes) == 40 {
			for i := range sizes {
				sizes[i] = Size
			}
		}
		mb, want := makeMB(t, sizes...)
		var got bytes.Buffer
		calls := 0
		err := WriteCoalesced(mb, func(p []byte) error {
			calls++
			if len(p) == 0 {
				t.Fatal("empty write")
			}
			if len(p) > MaxCoalesceSize {
				t.Fatal("write too large")
			}
			got.Write(p)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got.Bytes(), want) {
			t.Fatalf("sizes %v: stream mismatch", sizes)
		}
		maxCalls := (len(want) + MaxCoalesceSize - 1) / MaxCoalesceSize
		if calls > maxCalls {
			t.Fatalf("sizes %v: %d writes, want <= %d", sizes, calls, maxCalls)
		}
	}
}

func TestWriteCoalescedKeepsLargeWrappedBuffersInOneWrite(t *testing.T) {
	mb := MultiBuffer{FromBytes(bytes.Repeat([]byte{1}, 64<<10)), FromBytes(bytes.Repeat([]byte{2}, 64<<10))}
	calls := 0
	var got bytes.Buffer
	if err := WriteCoalesced(mb, func(p []byte) error { calls++; _, err := got.Write(p); return err }); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || got.Len() != 128<<10 {
		t.Fatalf("calls=%d bytes=%d", calls, got.Len())
	}
	if !bytes.Equal(got.Bytes()[:64<<10], bytes.Repeat([]byte{1}, 64<<10)) ||
		!bytes.Equal(got.Bytes()[64<<10:], bytes.Repeat([]byte{2}, 64<<10)) {
		t.Fatal("wrapped buffers changed")
	}
}

type batchConn struct {
	stat.Connection
	got bytes.Buffer
}

func (c *batchConn) WriteMultiBuffer(mb MultiBuffer) error {
	return WriteCoalesced(mb, func(p []byte) error { c.got.Write(p); return nil })
}
func (*batchConn) PrefersBatchWrites() {}

type counter struct{ v int64 }

func (c *counter) Value() int64      { return c.v }
func (c *counter) Set(v int64) int64 { o := c.v; c.v = v; return o }
func (c *counter) Add(v int64) int64 { c.v += v; return c.v }

var _ stats.Counter = (*counter)(nil)

func TestNewWriterKeepsBatchWriterBehindStats(t *testing.T) {
	inner := &batchConn{}
	cnt := &counter{}
	w := NewWriter(&stat.CounterConnection{Connection: inner, WriteCounter: cnt})
	mb, want := makeMB(t, Size, Size, 100)
	if err := w.WriteMultiBuffer(mb); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(inner.got.Bytes(), want) {
		t.Fatal("stream mismatch")
	}
	if cnt.v != int64(len(want)) {
		t.Fatalf("counter = %d, want %d", cnt.v, len(want))
	}
}

type chunkReader struct {
	data  []byte
	chunk int
}

func (r *chunkReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.data[:min(len(r.data), r.chunk)])
	r.data = r.data[n:]
	return n, nil
}

func TestReadBatch(t *testing.T) {
	_, want := makeMB(t, Size, Size, Size, Size, Size, Size, Size, Size, Size, 77)
	for _, chunk := range []int{1, 100, Size, 3 * Size, MaxBatchReadSize, 1 << 20} {
		r := &chunkReader{data: want, chunk: chunk}
		var got []byte
		for {
			mb, err := ReadBatch(r)
			if mb.Len() > MaxBatchReadSize {
				t.Fatal("batch too large")
			}
			if mb.Len() > int32(chunk) {
				t.Fatal("ReadBatch issued more than one Read")
			}
			for _, b := range mb {
				got = append(got, b.Bytes()...)
			}
			ReleaseMulti(mb)
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("chunk %d: stream mismatch", chunk)
		}
	}
}

type batchReadConn struct {
	stat.Connection
	r io.Reader
}

func (c *batchReadConn) ReadMultiBuffer() (MultiBuffer, error) { return ReadBatch(c.r) }
func (*batchReadConn) PrefersBatchReads()                      {}

func TestNewReaderKeepsBatchReaderBehindStats(t *testing.T) {
	_, want := makeMB(t, Size, Size, 5)
	cnt := &counter{}
	r := NewReader(&stat.CounterConnection{Connection: &batchReadConn{r: bytes.NewReader(want)}, ReadCounter: cnt})
	mb, err := r.ReadMultiBuffer()
	if err != nil {
		t.Fatal(err)
	}
	if mb.Len() != int32(len(want)) || cnt.v != int64(len(want)) {
		t.Fatalf("read %d, counted %d, want %d", mb.Len(), cnt.v, len(want))
	}
	ReleaseMulti(mb)
}

func TestBatchReadStateAdaptive(t *testing.T) {
	_, want := makeMB(t, Size, Size, Size, Size, Size, Size, Size, Size, 9)
	var s BatchReadState
	r := &chunkReader{data: want, chunk: 1 << 20}
	var got []byte
	var sizes []int32
	for {
		mb, err := s.ReadMultiBuffer(r)
		sizes = append(sizes, mb.Len())
		for _, b := range mb {
			got = append(got, b.Bytes()...)
		}
		ReleaseMulti(mb)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(got, want) {
		t.Fatal("stream mismatch")
	}
	// first read is a single Buffer, the following ones are batched
	if sizes[0] != Size || sizes[1] <= Size {
		t.Fatalf("unexpected read sizes %v", sizes)
	}

	// a trickle of small reads never leaves single-buffer mode
	var s2 BatchReadState
	r2 := &chunkReader{data: want, chunk: 100}
	for i := 0; i < 5; i++ {
		mb, _ := s2.ReadMultiBuffer(r2)
		if mb.Len() != 100 || s2 != (BatchReadState{}) {
			t.Fatalf("small read %d: got %d bytes", i, mb.Len())
		}
		ReleaseMulti(mb)
	}
}

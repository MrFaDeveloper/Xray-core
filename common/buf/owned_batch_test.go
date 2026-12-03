package buf

import (
	"bytes"
	"io"
	"testing"
	"testing/iotest"
)

func TestOwnedBatchReadKeepsOutstandingBuffer(t *testing.T) {
	prefix := bytes.Repeat([]byte{1}, Size)
	first := bytes.Repeat([]byte{2}, MaxBatchReadSize)
	second := bytes.Repeat([]byte{3}, MaxBatchReadSize)
	input := bytes.NewReader(bytes.Join([][]byte{prefix, first, second}, nil))

	state := NewOwnedBatchReadState()
	probe, err := state.ReadMultiBuffer(input)
	if err != nil || len(probe) != 1 || !bytes.Equal(probe[0].Bytes(), prefix) {
		t.Fatalf("initial read: len=%d, err=%v", probe.Len(), err)
	}
	ReleaseMulti(probe)

	readBatch := func() MultiBuffer {
		t.Helper()
		mb, err := state.ReadMultiBuffer(input)
		if err != nil || len(mb) != 1 || mb.Len() != MaxBatchReadSize {
			t.Fatalf("bulk read: buffers=%d, len=%d, err=%v", len(mb), mb.Len(), err)
		}
		return mb
	}

	held := readBatch()
	defer ReleaseMulti(held)
	next := readBatch()
	defer ReleaseMulti(next)
	if !bytes.Equal(held[0].Bytes(), first) || !bytes.Equal(next[0].Bytes(), second) {
		t.Fatal("reading a second batch changed outstanding data")
	}
	if got, err := state.ReadMultiBuffer(input); len(got) != 0 || err != io.EOF {
		t.Fatalf("EOF read: len=%d, err=%v", got.Len(), err)
	}
	if !bytes.Equal(held[0].Bytes(), first) || !bytes.Equal(next[0].Bytes(), second) {
		t.Fatal("an empty read changed outstanding data")
	}
}

func TestOwnedBatchReadReturnsDataWithEOFAndLeavesBulk(t *testing.T) {
	data := bytes.Repeat([]byte{2}, 523)
	state := NewOwnedBatchReadState()
	state.bulk = true
	mb, err := state.ReadMultiBuffer(iotest.DataErrReader(bytes.NewReader(data)))
	defer ReleaseMulti(mb)
	if err != io.EOF || len(mb) != 1 || !bytes.Equal(mb[0].Bytes(), data) {
		t.Fatalf("partial bulk read: len=%d, err=%v", mb.Len(), err)
	}
	if state.bulk {
		t.Fatal("a small bulk read must restore the ordinary buffer size")
	}
}

func TestOwnedBatchReleaseRemainsIdempotent(t *testing.T) {
	mb, err := readOwnedBatch(bytes.NewReader([]byte("first")))
	if err != nil || len(mb) != 1 {
		t.Fatalf("bulk read: len=%d, err=%v", mb.Len(), err)
	}
	released := mb[0]
	released.Release()
	next, err := readOwnedBatch(bytes.NewReader([]byte("second")))
	defer ReleaseMulti(next)
	if err != nil || len(next) != 1 {
		t.Fatalf("bulk read: len=%d, err=%v", next.Len(), err)
	}
	released.Release()
	if string(next[0].Bytes()) != "second" {
		t.Fatal("repeated release affected a later reader")
	}
}

func BenchmarkReadBatchOwnership64K(b *testing.B) {
	payload := bytes.Repeat([]byte{7}, MaxBatchReadSize)
	for _, tc := range []struct {
		name string
		read func(io.Reader) (MultiBuffer, error)
	}{
		{name: "copy_to_size_buffers", read: ReadBatch},
		{name: "owned_single_buffer", read: readOwnedBatch},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(payload)))
			reader := bytes.NewReader(payload)
			for i := 0; i < b.N; i++ {
				reader.Reset(payload)
				mb, err := tc.read(reader)
				if err != nil || mb.Len() != int32(len(payload)) {
					b.Fatalf("read len=%d err=%v", mb.Len(), err)
				}
				ReleaseMulti(mb)
			}
		})
	}
}

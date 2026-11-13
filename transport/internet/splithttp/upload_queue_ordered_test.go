package splithttp

import (
	"bytes"
	"io"
	"testing"
	"time"
)

func TestUploadQueuePartialOrderedAndReordered(t *testing.T) {
	for _, order := range [][]int{{0, 1, 2}, {2, 0, 1}, {1, 2, 0}} {
		q := NewUploadQueue(10)
		var want []byte
		for i := 0; i < 3; i++ {
			want = append(want, bytes.Repeat([]byte{byte(i + 1)}, 10001)...)
		}
		for _, seq := range order {
			owner := getPayloadBuffer(10001)
			p := owner.data
			copy(p, want[seq*10001:(seq+1)*10001])
			if err := q.Push(Packet{Payload: p, pooled: owner, Seq: uint64(seq)}); err != nil {
				t.Fatal(err)
			}
		}
		var got []byte
		read := make([]byte, 513)
		for len(got) < len(want) {
			n, err := q.Read(read)
			if err != nil || n == 0 {
				t.Fatalf("order=%v read=%d err=%v", order, n, err)
			}
			got = append(got, read[:n]...)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("order=%v: byte stream changed", order)
		}
	}
}

func TestUploadQueueEmptyPacketAndDuplicate(t *testing.T) {
	q := NewUploadQueue(10)
	for _, p := range []Packet{{Seq: 0}, {Seq: 1, Payload: []byte("hello")},
		{Seq: 1, Payload: []byte("duplicate")}, {Seq: 2, Payload: []byte("world")}} {
		if err := q.Push(p); err != nil {
			t.Fatal(err)
		}
	}
	got := make([]byte, 10)
	if _, err := io.ReadFull(q, got); err != nil {
		t.Fatal(err)
	}
	if string(got) != "helloworld" {
		t.Fatalf("got %q", got)
	}
}

func TestUploadQueueCloseUnblocksMissingSequence(t *testing.T) {
	q := NewUploadQueue(10)
	if err := q.Push(Packet{Seq: 1, Payload: []byte("later")}); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := q.Read(make([]byte, 10)); done <- err }()
	q.Close()
	select {
	case err := <-done:
		if err != io.EOF {
			t.Fatalf("got %v, want EOF", err)
		}
	case <-time.After(time.Second):
		t.Fatal("read did not unblock")
	}
}

func TestUploadQueueAllowsOriginalReorderingBoundary(t *testing.T) {
	q := NewUploadQueue(10)
	defer q.Close()
	produced := make(chan error, 1)
	go func() {
		for seq := uint64(1); seq <= 11; seq++ {
			if err := q.Push(Packet{Seq: seq, Payload: []byte{byte(seq)}}); err != nil {
				produced <- err
				return
			}
		}
		produced <- q.Push(Packet{Seq: 0, Payload: []byte{0}})
	}()
	got := make([]byte, 12)
	if _, err := io.ReadFull(q, got); err != nil {
		t.Fatal(err)
	}
	if err := <-produced; err != nil {
		t.Fatal(err)
	}
	for seq, value := range got {
		if value != byte(seq) {
			t.Fatalf("byte %d is %d", seq, value)
		}
	}
}

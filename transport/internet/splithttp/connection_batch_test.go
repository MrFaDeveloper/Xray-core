package splithttp

import (
	"bytes"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/signal/done"
)

func checkOrdinaryBatch(t *testing.T, mb buf.MultiBuffer, want []byte) {
	t.Helper()
	var got []byte
	for _, part := range mb {
		if part.Cap() != buf.Size || part.UDP != nil {
			t.Fatal("packet-up changed ordinary Buffer contract")
		}
		got = append(got, part.Bytes()...)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("batch payload differs: got %d, want %d", len(got), len(want))
	}
}

func TestSplitConnPacketBatchAdaptiveAndIndependentStorage(t *testing.T) {
	q := NewUploadQueue(10)
	defer q.Close()
	c := &splitConn{reader: q}
	payload := make([]byte, 100<<10)
	for i := range payload {
		payload[i] = byte(i*17 + 3)
	}
	for seq, data := range [][]byte{payload, bytes.Repeat([]byte{2}, 2000), bytes.Repeat([]byte{3}, 24<<10)} {
		if err := q.Push(Packet{Seq: uint64(seq), Payload: data}); err != nil {
			t.Fatal(err)
		}
	}
	prefix := make([]byte, 137)
	if _, err := io.ReadFull(c, prefix); err != nil || !bytes.Equal(prefix, payload[:137]) {
		t.Fatal("partial Read changed bytes")
	}
	var saved buf.MultiBuffer
	off := 137
	for _, wantSize := range []int{8192, 65536, len(payload) - 137 - 8192 - 65536} {
		mb, err := c.ReadMultiBuffer()
		gotSize := mb.Len()
		if err != nil || int(gotSize) != wantSize {
			buf.ReleaseMulti(mb)
			t.Fatalf("adaptive batch: %d %v, want %d", gotSize, err, wantSize)
		}
		checkOrdinaryBatch(t, mb, payload[off:off+wantSize])
		off += wantSize
		saved = append(saved, mb...)
	}
	if q.nextSeq != 1 || len(q.pushedPackets) != 2 {
		t.Fatal("batch consumed the next Seq")
	}
	expected := append([]byte(nil), payload[137:]...)
	clear(payload) // the original storage is no longer owned by the queue
	checkOrdinaryBatch(t, saved, expected)
	buf.ReleaseMulti(saved)
	for _, wantSize := range []int{2000, 8192, 16384} {
		mb, err := c.ReadMultiBuffer()
		gotSize := mb.Len()
		if err != nil || int(gotSize) != wantSize {
			buf.ReleaseMulti(mb)
			t.Fatalf("return to adaptive idle/bulk: %d %v", gotSize, err)
		}
		value := byte(3)
		if wantSize == 2000 {
			value = 2
		}
		checkOrdinaryBatch(t, mb, bytes.Repeat([]byte{value}, wantSize))
		buf.ReleaseMulti(mb)
	}
	q.Close()
	if mb, err := c.ReadMultiBuffer(); len(mb) != 0 || err != io.EOF {
		buf.ReleaseMulti(mb)
		t.Fatalf("closed batch: %v", err)
	}
}

func TestSplitConnPacketBatchReorderedEmptyDuplicate(t *testing.T) {
	q := NewUploadQueue(10)
	defer q.Close()
	c := &splitConn{reader: q}
	for _, p := range []Packet{{Seq: 2, Payload: []byte("later")}, {Seq: 0}, {Seq: 1, Payload: []byte("first")}, {Seq: 1, Payload: []byte("duplicate")}, {Seq: 3, Payload: []byte("end")}} {
		if err := q.Push(p); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []string{"first", "later", "end"} {
		mb, err := c.ReadMultiBuffer()
		if err != nil {
			buf.ReleaseMulti(mb)
			t.Fatal(err)
		}
		checkOrdinaryBatch(t, mb, []byte(want))
		buf.ReleaseMulti(mb)
	}
}

func TestSplitConnPacketBatchOwnershipRaces(t *testing.T) {
	const packetSize = 16384
	for trial := 0; trial < 16; trial++ {
		q := NewUploadQueue(64)
		var seq atomic.Uint64
		var writers sync.WaitGroup
		for worker := 0; worker < 4; worker++ {
			writers.Add(1)
			go func() {
				defer writers.Done()
				for i := 0; i < 8; i++ {
					number := seq.Add(1) - 1
					owner := getPayloadBuffer(packetSize)
					for j := range owner.data {
						owner.data[j] = byte(number)
					}
					if err := q.Push(Packet{Seq: number, Payload: owner.data, pooled: owner}); err != nil {
						putPayloadBuffer(owner)
						return
					}
				}
			}()
		}
		first := make(chan struct{})
		finished := make(chan error, 1)
		go func() {
			c := &splitConn{reader: q}
			offset := 0
			notified := false
			for {
				mb, err := c.ReadMultiBuffer()
				if len(mb) > 0 && !notified {
					close(first)
					notified = true
				}
				for _, part := range mb {
					for _, value := range part.Bytes() {
						if value != byte(offset/packetSize) {
							buf.ReleaseMulti(mb)
							finished <- fmt.Errorf("batch payload changed at byte %d", offset)
							return
						}
						offset++
					}
				}
				buf.ReleaseMulti(mb)
				if err != nil {
					if err == io.EOF {
						finished <- nil
					} else {
						finished <- err
					}
					return
				}
			}
		}()
		select {
		case <-first:
		case err := <-finished:
			t.Fatalf("read failed before close: %v", err)
		case <-time.After(time.Second):
			t.Fatal("first batch did not arrive")
		}
		q.Close()
		writers.Wait()
		select {
		case err := <-finished:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("batch reader did not wake")
		}
	}
}

func TestSplitConnPacketBatchDoesNotWaitForNextPost(t *testing.T) {
	q := NewUploadQueue(10)
	defer q.Close()
	if err := q.Push(Packet{Seq: 0, Payload: []byte("short")}); err != nil {
		t.Fatal(err)
	}
	type response struct {
		mb  buf.MultiBuffer
		err error
	}
	result := make(chan response, 1)
	go func() { mb, err := (&splitConn{reader: q}).ReadMultiBuffer(); result <- response{mb, err} }()
	select {
	case r := <-result:
		defer buf.ReleaseMulti(r.mb)
		if r.err != nil {
			t.Fatal(r.err)
		}
		checkOrdinaryBatch(t, r.mb, []byte("short"))
	case <-time.After(time.Second):
		t.Fatal("short POST waited for another Seq")
	}
}

func TestSplitConnGenericAndStreamReadersPreserveAdaptivePath(t *testing.T) {
	for _, stream := range []bool{false, true} {
		data := bytes.Repeat([]byte{7}, 100<<10)
		var reader io.ReadCloser = io.NopCloser(bytes.NewReader(data))
		if stream {
			q := NewUploadQueue(10)
			if err := q.Push(Packet{Reader: &httpServerConn{Instance: done.New(), Reader: bytes.NewReader(data)}}); err != nil {
				t.Fatal(err)
			}
			reader = q
		}
		c := &splitConn{reader: reader}
		off := 0
		for _, wantSize := range []int{8192, 65536, len(data) - 8192 - 65536} {
			mb, err := c.ReadMultiBuffer()
			if err != nil || int(mb.Len()) != wantSize {
				buf.ReleaseMulti(mb)
				t.Fatalf("stream=%v adaptive fallback: %v", stream, err)
			}
			checkOrdinaryBatch(t, mb, data[off:off+wantSize])
			off += wantSize
			buf.ReleaseMulti(mb)
		}
		reader.Close()
	}
}

func TestSplitConnPacketBatchCloseUnblocksGap(t *testing.T) {
	q := NewUploadQueue(10)
	owner := getPayloadBuffer(65536)
	if err := q.Push(Packet{Seq: 1, Payload: owner.data, pooled: owner}); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { mb, err := (&splitConn{reader: q}).ReadMultiBuffer(); buf.ReleaseMulti(mb); result <- err }()
	q.Close()
	select {
	case err := <-result:
		if err != io.EOF {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("batch read did not wake on close")
	}
}

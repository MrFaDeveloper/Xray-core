package splithttp

import (
	"bytes"
	"fmt"
	"io"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/signal/done"
)

func TestPacketReleaseClearsOwnership(t *testing.T) {
	owner := getPayloadBuffer(4096)
	b := owner.data
	p := Packet{Payload: b, pooled: owner, Seq: 12}
	p.release()
	if p.Payload != nil || p.pooled != nil || p.Reader != nil || p.Seq != 0 {
		t.Fatal("released packet still retains ownership")
	}
	p.release() // A second release of the cleared packet cannot return it twice.
}

func TestUploadQueueCloseClearsPendingHeapAndChannel(t *testing.T) {
	q := NewUploadQueue(4)
	for _, seq := range []uint64{2, 0, 1} {
		owner := getPayloadBuffer(65536)
		b := owner.data
		b[0] = byte(seq)
		if err := q.Push(Packet{Payload: b, pooled: owner, Seq: seq}); err != nil {
			t.Fatal(err)
		}
	}
	out := make([]byte, 1)
	if n, err := q.Read(out); n != 1 || err != nil || out[0] != 0 {
		t.Fatalf("read: %d %v", n, err)
	}
	if !q.hasPending || len(q.heap) != 1 || len(q.pushedPackets) != 1 {
		t.Fatal("fixture did not exercise all three owners")
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	if q.hasPending || q.pending.Payload != nil || q.pending.pooled != nil || q.heap != nil || len(q.pushedPackets) != 0 {
		t.Fatal("closed queue retains payload references")
	}
	if n, err := q.Read(out); n != 0 || err != io.EOF {
		t.Fatalf("closed read: %d %v", n, err)
	}
	owner := getPayloadBuffer(4096)
	b := owner.data
	if err := q.Push(Packet{Payload: b, pooled: owner}); err == nil {
		t.Fatal("closed queue accepted a packet")
	}
	// Push rejected it before transfer; the caller still owns it.
	b[0] = 7
	putPayloadBuffer(owner)
}

func TestUploadQueueCloseUnblocksFullPush(t *testing.T) {
	q := NewUploadQueue(1)
	if err := q.Push(Packet{Seq: 1}); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	owner := getPayloadBuffer(4096)
	b := owner.data
	go func() { result <- q.Push(Packet{Seq: 2, Payload: b, pooled: owner}) }()
	deadline := time.Now().Add(time.Second)
	for q.pushGate.TryLock() {
		q.pushGate.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("sender never entered Push")
		}
		runtime.Gosched()
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("full queue accepted after close without a reader")
		}
		putPayloadBuffer(owner) // error leaves ownership with caller
	case <-time.After(time.Second):
		t.Fatal("blocked Push did not wake")
	}
}

type blockingUploadReader struct{ started, release chan struct{} }

func (b *blockingUploadReader) Read([]byte) (int, error) {
	close(b.started)
	<-b.release
	return 0, io.EOF
}

func TestUploadQueueCloseDoesNotWaitForStreamBodyRead(t *testing.T) {
	body := &blockingUploadReader{make(chan struct{}), make(chan struct{})}
	reader := &httpServerConn{Instance: done.New(), Reader: body}
	q := NewUploadQueue(1)
	if err := q.Push(Packet{Reader: reader}); err != nil {
		t.Fatal(err)
	}
	read := make(chan error, 1)
	go func() { _, err := q.Read(make([]byte, 1)); read <- err }()
	<-body.started
	closed := make(chan error, 1)
	go func() { closed <- q.Close() }()
	select {
	case err := <-closed:
		if err != nil || !reader.Done() {
			t.Fatalf("stream cancellation: %v", err)
		}
	case <-time.After(time.Second):
		close(body.release)
		t.Fatal("Close waits for body Read before waking its handler")
	}
	close(body.release)
	if err := <-read; err != io.EOF {
		t.Fatal(err)
	}
}

func TestUploadQueuePushReadCloseRaces(t *testing.T) {
	for trial := 0; trial < 50; trial++ {
		q := NewUploadQueue(512)
		var seq atomic.Uint64
		var writers sync.WaitGroup
		for worker := 0; worker < 4; worker++ {
			writers.Add(1)
			go func() {
				defer writers.Done()
				for i := 0; i < 32; i++ {
					number := seq.Add(1) - 1
					owner := getPayloadBuffer(8192)
					b := owner.data
					for j := range b {
						b[j] = byte(number)
					}
					if err := q.Push(Packet{Payload: b, pooled: owner, Seq: number}); err != nil {
						putPayloadBuffer(owner)
						return
					}
				}
			}()
		}
		read := make(chan error, 1)
		firstRead := make(chan struct{})
		var readOnce sync.Once
		go func() {
			var packet uint64
			for {
				b := make([]byte, 8192)
				n, err := io.ReadFull(q, b)
				if n > 0 && !bytes.Equal(b[:n], bytes.Repeat([]byte{byte(packet)}, n)) {
					read <- fmt.Errorf("corrupted packet %d", packet)
					return
				}
				if n > 0 {
					readOnce.Do(func() { close(firstRead) })
				}
				if err != nil {
					read <- err
					return
				}
				packet++
			}
		}()
		select {
		case <-firstRead:
		case err := <-read:
			t.Fatalf("read failed before close: %v", err)
		case <-time.After(time.Second):
			t.Fatal("no packet was consumed")
		}
		q.Close()
		writers.Wait()
		select {
		case err := <-read:
			if err != io.EOF && err != io.ErrUnexpectedEOF {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("concurrent read did not wake")
		}
	}
}

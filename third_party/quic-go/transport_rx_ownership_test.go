package quic

import (
	"bytes"
	"context"
	"testing"
)

func packetWithPayload(payload []byte) receivedPacket {
	buffer := getPacketBuffer()
	buffer.Data = append(buffer.Data, payload...)
	return receivedPacket{buffer: buffer, data: buffer.Data}
}

func requireBufferRefs(t *testing.T, p receivedPacket, want int) {
	t.Helper()
	if p.buffer.refCount != want {
		t.Fatalf("packet buffer refs = %d, want %d", p.buffer.refCount, want)
	}
}

func TestTransportReceiveTerminalDropsReleaseBuffers(t *testing.T) {
	t.Run("empty packet", func(t *testing.T) {
		p := packetWithPayload(nil)
		tr := &Transport{}
		tr.handlePacket(p)
		// Empty packets terminate before any queue or handler handoff.
		requireBufferRefs(t, p, 0)
	})

	t.Run("non-QUIC packet before reader", func(t *testing.T) {
		p := packetWithPayload([]byte("not-quic"))
		tr := &Transport{nonQUICPackets: make(chan receivedPacket, 1)}
		tr.handleNonQUICPacket(p)
		if len(tr.nonQUICPackets) != 0 {
			t.Fatal("packet was queued without an active non-QUIC reader")
		}
		requireBufferRefs(t, p, 0)
	})

	t.Run("full non-QUIC queue", func(t *testing.T) {
		queue := make(chan receivedPacket, maxQueuedNonQUICPackets)
		for i := 0; i < cap(queue); i++ {
			queue <- receivedPacket{}
		}
		p := packetWithPayload([]byte("non-quic-overflow"))
		tr := &Transport{nonQUICPackets: queue}
		tr.readingNonQUICPackets.Store(true)
		tr.handleNonQUICPacket(p)
		if len(queue) != cap(queue) {
			t.Fatalf("queued packets = %d, want full capacity %d", len(queue), cap(queue))
		}
		requireBufferRefs(t, p, 0)
	})
}

func TestTransportReadNonQUICPacketTransfersThenReleasesBuffer(t *testing.T) {
	const payload = "ordinary local datagram"
	p := packetWithPayload([]byte(payload))
	queue := make(chan receivedPacket, 1)
	tr := &Transport{
		nonQUICPackets: queue,
		listening:      make(chan struct{}),
	}
	// Mark init complete without starting a listener or opening a socket.
	tr.initOnce.Do(func() {})
	tr.readingNonQUICPackets.Store(true)
	tr.handleNonQUICPacket(p)

	if len(queue) != 1 {
		t.Fatalf("accepted queue length = %d, want 1", len(queue))
	}
	queued := <-queue
	if queued.buffer != p.buffer {
		t.Fatal("accepted packet did not retain its backing buffer in the queue")
	}
	queue <- queued
	requireBufferRefs(t, p, 1)

	got := make([]byte, len(payload))
	n, _, err := tr.ReadNonQUICPacket(context.Background(), got)
	if err != nil {
		t.Fatalf("ReadNonQUICPacket error = %v", err)
	}
	if n != len(payload) || !bytes.Equal(got, []byte(payload)) {
		t.Fatalf("copied packet = %q (%d bytes), want %q", got[:n], n, payload)
	}
	requireBufferRefs(t, p, 0)
}

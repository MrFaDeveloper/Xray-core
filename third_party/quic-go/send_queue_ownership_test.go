package quic

import (
	"bytes"
	"errors"
	"net"
	"testing"

	"github.com/apernet/quic-go/internal/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func TestSendQueueRunReleasesAfterWriteReturnsFatalError(t *testing.T) {
	ctrl := gomock.NewController(t)
	conn := NewMockSendConn(ctrl)
	queue := newSendQueue(conn).(*sendQueue)
	payload := getPacketWithContents([]byte("live-until-write-returns"))
	writeErr := errors.New("synthetic fatal write")
	observedRefs := -1

	conn.EXPECT().Write(gomock.Any(), uint16(0), protocol.ECNUnsupported).DoAndReturn(
		func(data []byte, _ uint16, _ protocol.ECN) error {
			if !bytes.Equal(data, []byte("live-until-write-returns")) {
				t.Errorf("Write saw %q, want original payload", data)
			}
			observedRefs = payload.refCount
			return writeErr
		},
	)
	queue.Send(payload, 0, protocol.ECNUnsupported)
	if got := payload.refCount; got != 1 {
		t.Fatalf("refs while queued = %d, want 1", got)
	}

	require.ErrorIs(t, queue.Run(), writeErr)
	require.Equal(t, 1, observedRefs, "Run must retain the buffer throughout Write")
	require.Zero(t, payload.refCount, "Run must release the completed write even on fatal error")
}

func TestSendQueueProbeReleasesAfterWriteToReturns(t *testing.T) {
	ctrl := gomock.NewController(t)
	conn := NewMockSendConn(ctrl)
	queue := newSendQueue(conn).(*sendQueue)
	payload := getPacketWithContents([]byte("probe-payload"))
	addr := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 443}
	observedRefs := -1

	conn.EXPECT().WriteTo(gomock.Any(), addr, packetInfo{}).DoAndReturn(
		func(data []byte, _ net.Addr, _ packetInfo) error {
			if !bytes.Equal(data, []byte("probe-payload")) {
				t.Errorf("WriteTo saw %q, want original payload", data)
			}
			observedRefs = payload.refCount
			return errors.New("synthetic probe write error")
		},
	)
	queue.SendProbe(payload, addr, packetInfo{})

	require.Equal(t, 1, observedRefs, "WriteTo must see the live buffer")
	require.Zero(t, payload.refCount, "SendProbe must release after WriteTo returns")
}

func TestSendQueueSendReleasesOnlyOnStoppedNotEnqueuedArm(t *testing.T) {
	queue := newSendQueue(nil).(*sendQueue)
	queued := make([]*packetBuffer, sendQueueCapacity)
	for i := range queued {
		queued[i] = getPacketWithContents([]byte("queued"))
		queue.Send(queued[i], 0, protocol.ECNUnsupported)
	}
	require.True(t, queue.WouldBlock())

	stalled := getPacketWithContents([]byte("not-enqueued-while-running"))
	require.Panics(t, func() { queue.Send(stalled, 0, protocol.ECNUnsupported) })
	require.Equal(t, 1, stalled.refCount, "ordinary full-queue panic must leave caller ownership intact")
	stalled.Release()

	close(queue.runStopped)
	stopped := getPacketWithContents([]byte("not-enqueued-after-stop"))
	queue.Send(stopped, 0, protocol.ECNUnsupported)
	require.Zero(t, stopped.refCount, "full queue plus closed runStopped must release the rejected buffer")

	for range sendQueueCapacity {
		(<-queue.queue).buf.Release()
	}
	require.False(t, queue.WouldBlock())
}

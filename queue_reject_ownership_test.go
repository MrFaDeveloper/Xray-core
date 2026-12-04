package quic

import (
	"testing"

	"github.com/apernet/quic-go/internal/protocol"
	"github.com/apernet/quic-go/internal/utils"
	"github.com/stretchr/testify/require"
)

func q02Packet(payload string) receivedPacket {
	buffer := getPacketBuffer()
	buffer.Data = append(buffer.Data[:0], payload...)
	return receivedPacket{buffer: buffer, data: buffer.Data}
}

func q02RequireRefs(t *testing.T, p receivedPacket, want int) {
	t.Helper()
	require.Equal(t, want, p.buffer.refCount)
}

func q02ReleaseParentLease(p receivedPacket) {
	p.buffer.Decrement()
	p.buffer.MaybeRelease()
}

func newFullConnPacketQueue() *Conn {
	conn := &Conn{}
	conn.receivedPackets.Init(protocol.MaxConnUnprocessedPackets)
	for range protocol.MaxConnUnprocessedPackets {
		conn.receivedPackets.PushBack(receivedPacket{})
	}
	return conn
}

func TestServerReceiveQueueRejectsReleaseOneLease(t *testing.T) {
	t.Run("full queue", func(t *testing.T) {
		server := &baseServer{
			receivedPackets: make(chan receivedPacket, 1),
			errorChan:       make(chan struct{}),
			logger:          utils.DefaultLogger,
		}
		server.receivedPackets <- receivedPacket{}
		p := q02Packet("server-full")
		server.handlePacket(p)
		q02RequireRefs(t, p, 0)
		require.Len(t, server.receivedPackets, 1)
	})

	t.Run("closed error channel with full queue", func(t *testing.T) {
		server := &baseServer{
			receivedPackets: make(chan receivedPacket, 1),
			errorChan:       make(chan struct{}),
		}
		server.receivedPackets <- receivedPacket{}
		close(server.errorChan)
		p := q02Packet("server-closed")
		server.handlePacket(p)
		q02RequireRefs(t, p, 0)
		require.Len(t, server.receivedPackets, 1)
	})

	t.Run("accepted queue retains packet", func(t *testing.T) {
		server := &baseServer{
			receivedPackets: make(chan receivedPacket, 1),
			errorChan:       make(chan struct{}),
		}
		p := q02Packet("server-accepted")
		server.handlePacket(p)
		q02RequireRefs(t, p, 1)
		queued := <-server.receivedPackets
		require.Same(t, p.buffer, queued.buffer)
		queued.buffer.Release()
		q02RequireRefs(t, p, 0)
	})

	t.Run("legacy nil buffer", func(t *testing.T) {
		server := &baseServer{
			receivedPackets: make(chan receivedPacket, 1),
			errorChan:       make(chan struct{}),
			logger:          utils.DefaultLogger,
		}
		server.receivedPackets <- receivedPacket{}
		require.NotPanics(t, func() { server.handlePacket(receivedPacket{data: []byte("legacy")}) })
	})
}

func TestConnReceiveQueueRejectsReleaseOneLease(t *testing.T) {
	t.Run("full queue", func(t *testing.T) {
		conn := newFullConnPacketQueue()
		p := q02Packet("conn-full")
		conn.handlePacket(p)
		q02RequireRefs(t, p, 0)
		require.Equal(t, protocol.MaxConnUnprocessedPackets, conn.receivedPackets.Len())
	})

	t.Run("accepted queue retains packet", func(t *testing.T) {
		conn := &Conn{}
		conn.receivedPackets.Init(1)
		p := q02Packet("conn-accepted")
		conn.handlePacket(p)
		q02RequireRefs(t, p, 1)
		queued := conn.receivedPackets.PopFront()
		require.Same(t, p.buffer, queued.buffer)
		queued.buffer.Release()
		q02RequireRefs(t, p, 0)
	})

	t.Run("legacy nil buffer", func(t *testing.T) {
		conn := newFullConnPacketQueue()
		require.NotPanics(t, func() { conn.handlePacket(receivedPacket{data: []byte("legacy")}) })
	})
}

func TestQueueRejectOnlyDecrementsOneSharedBufferLease(t *testing.T) {
	t.Run("server", func(t *testing.T) {
		server := &baseServer{
			receivedPackets: make(chan receivedPacket, 1),
			errorChan:       make(chan struct{}),
			logger:          utils.DefaultLogger,
		}
		server.receivedPackets <- receivedPacket{}
		p := q02Packet("shared-server")
		p.buffer.Split()
		server.handlePacket(p)
		q02RequireRefs(t, p, 1)
		q02ReleaseParentLease(p)
		q02RequireRefs(t, p, 0)
	})

	t.Run("connection", func(t *testing.T) {
		conn := newFullConnPacketQueue()
		p := q02Packet("shared-conn")
		p.buffer.Split()
		conn.handlePacket(p)
		q02RequireRefs(t, p, 1)
		q02ReleaseParentLease(p)
		q02RequireRefs(t, p, 0)
	})
}

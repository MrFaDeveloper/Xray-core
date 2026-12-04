//go:build linux

package quic

import (
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/net/ipv4"
)

type adaptiveBatchReply struct {
	wantWidth int
	n         int
	data      []string
	err       error
}

type adaptiveBatchFake struct {
	t       *testing.T
	replies []adaptiveBatchReply
	widths  []int
	index   int
}

func (f *adaptiveBatchFake) ReadBatch(ms []ipv4.Message, flags int) (int, error) {
	f.t.Helper()
	require.Zero(f.t, flags)
	require.Less(f.t, f.index, len(f.replies), "unexpected extra ReadBatch")
	r := f.replies[f.index]
	f.index++
	f.widths = append(f.widths, len(ms))
	require.Equal(f.t, r.wantWidth, len(ms))
	require.GreaterOrEqual(f.t, len(ms), r.n)
	require.Equal(f.t, r.n, len(r.data))
	for i, data := range r.data {
		copy(ms[i].Buffers[0], data)
		ms[i].N = len(data)
		ms[i].NN = 0
		ms[i].Addr = &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 43210}
	}
	return r.n, r.err
}

func newAdaptiveTestConn(t *testing.T, replies []adaptiveBatchReply) (*oobConn, *adaptiveBatchFake) {
	t.Helper()
	udp := newUDPConnLocalhost(t)
	c, err := newConn(udp, true, true)
	require.NoError(t, err)
	fake := &adaptiveBatchFake{t: t, replies: replies}
	c.batchConn = fake
	c.adaptiveReadBatch = true
	return c, fake
}

func TestAdaptiveReadBatchOptInIsPlainUDPOnly(t *testing.T) {
	udp := newUDPConnLocalhost(t)
	t.Setenv("QUIC_GO_ENABLE_ADAPTIVE_UDP_RX_BATCH", "")
	c, err := newConn(udp, true, true)
	require.NoError(t, err)
	require.False(t, c.adaptiveReadBatch)

	t.Setenv("QUIC_GO_ENABLE_ADAPTIVE_UDP_RX_BATCH", "1")
	c, err = newConn(udp, true, true)
	require.NoError(t, err)
	require.True(t, c.adaptiveReadBatch)
	require.Equal(t, batchSize, c.readBatchSize)

	wrapped := &adaptiveBatchConnWrapper{UDPConn: udp}
	c, err = newConn(wrapped, true, true)
	require.NoError(t, err)
	require.False(t, c.adaptiveReadBatch, "caller-provided batchConn must not inherit the plain-UDP adaptive gate")
}

type adaptiveBatchConnWrapper struct{ *net.UDPConn }

func (c *adaptiveBatchConnWrapper) ReadBatch(ms []ipv4.Message, flags int) (int, error) {
	return ipv4.NewPacketConn(c.UDPConn).ReadBatch(ms, flags)
}

func TestAdaptiveReadBatchUsesObservedFillWidths(t *testing.T) {
	var replies []adaptiveBatchReply
	for i := 0; i < 8; i++ {
		replies = append(replies, adaptiveBatchReply{wantWidth: batchSize, n: 2, data: []string{"under-a", "under-b"}})
	}
	replies = append(replies,
		adaptiveBatchReply{wantWidth: batchSize / 2, n: batchSize / 2, data: []string{"full-0", "full-1", "full-2", "full-3"}},
		adaptiveBatchReply{wantWidth: batchSize, n: batchSize, data: []string{"full-0", "full-1", "full-2", "full-3", "full-4", "full-5", "full-6", "full-7"}},
	)
	c, fake := newAdaptiveTestConn(t, replies)
	for i := 0; i < 8; i++ {
		for j := 0; j < 2; j++ {
			p, err := c.ReadPacket()
			require.NoError(t, err)
			require.Contains(t, string(p.data), "under-")
			p.buffer.Release()
		}
	}
	require.Equal(t, batchSize/2, c.readBatchSize)
	for _, count := range []int{batchSize / 2, batchSize} {
		for i := 0; i < count; i++ {
			p, err := c.ReadPacket()
			require.NoError(t, err)
			require.Contains(t, string(p.data), "full-")
			p.buffer.Release()
		}
	}
	require.Equal(t, []int{8, 8, 8, 8, 8, 8, 8, 8, 4, 8}, fake.widths)
	// This scripted seam is deliberately independent of net.PacketConn and the kernel.
	require.Equal(t, len(replies), fake.index)
}

func TestAdaptiveReadBatchEmptyAndErrorRetriesDoNotReplayStaleMessages(t *testing.T) {
	replies := []adaptiveBatchReply{
		{wantWidth: batchSize, n: 2, data: []string{"old-A", "old-B"}},
		{wantWidth: batchSize, n: 0, err: syscall.EAGAIN},
		{wantWidth: batchSize, n: 0},
		{wantWidth: batchSize, n: 1, data: []string{"fresh"}},
	}
	c, fake := newAdaptiveTestConn(t, replies)
	for _, want := range []string{"old-A", "old-B"} {
		p, err := c.ReadPacket()
		require.NoError(t, err)
		require.Equal(t, want, string(p.data))
		p.buffer.Release()
	}
	_, err := c.ReadPacket()
	require.ErrorIs(t, err, syscall.EAGAIN)

	empty, err := c.ReadPacket()
	require.NoError(t, err)
	require.Empty(t, empty.data, "zero-message refill must not hand back the previous packet")
	require.Nil(t, empty.buffer, "zero-message refill must not transfer buffer ownership")

	p, err := c.ReadPacket()
	require.NoError(t, err)
	require.Equal(t, "fresh", string(p.data))
	p.buffer.Release()
	require.Equal(t, []int{batchSize, batchSize, batchSize, batchSize}, fake.widths)
	require.Equal(t, len(replies), fake.index)
}

func TestAdaptiveReadBatchNativeLoopbackShrinksAfterUnderfilledRefills(t *testing.T) {
	udp := newUDPConnLocalhost(t)
	t.Setenv("QUIC_GO_ENABLE_ADAPTIVE_UDP_RX_BATCH", "1")
	c, err := newConn(udp, true, true)
	require.NoError(t, err)
	require.True(t, c.adaptiveReadBatch)
	sender, err := net.DialUDP("udp", nil, udp.LocalAddr().(*net.UDPAddr))
	require.NoError(t, err)
	t.Cleanup(func() { _ = sender.Close() })
	for i := 0; i < 8; i++ {
		payload := []byte{byte(i + 1)}
		_, err := sender.Write(payload)
		require.NoError(t, err)
		require.NoError(t, udp.SetReadDeadline(time.Now().Add(time.Second)))
		p, err := c.ReadPacket()
		require.NoError(t, err)
		require.Equal(t, payload, p.data)
		p.buffer.Release()
	}
	require.Equal(t, batchSize/2, c.readBatchSize)
}

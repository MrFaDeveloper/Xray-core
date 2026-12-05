//go:build linux

package quic

import (
	"bytes"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"
	"unsafe"

	"github.com/apernet/quic-go/internal/monotime"
	"github.com/apernet/quic-go/internal/protocol"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func setTestUDPGRO(t *testing.T, c *net.UDPConn, enabled bool) bool {
	t.Helper()
	value := 0
	if enabled {
		value = 1
	}
	raw, err := c.SyscallConn()
	require.NoError(t, err)
	var optionErr error
	err = raw.Control(func(fd uintptr) {
		optionErr = unix.SetsockoptInt(int(fd), unix.SOL_UDP, unix.UDP_GRO, value)
	})
	require.NoError(t, err)
	if optionErr != nil {
		return false
	}
	var actual int
	err = raw.Control(func(fd uintptr) {
		actual, optionErr = unix.GetsockoptInt(int(fd), unix.SOL_UDP, unix.UDP_GRO)
	})
	require.NoError(t, err)
	require.NoError(t, optionErr)
	return (actual != 0) == enabled
}

func testUDPGROEnabled(t *testing.T, c *net.UDPConn) bool {
	t.Helper()
	raw, err := c.SyscallConn()
	require.NoError(t, err)
	var actual int
	var optionErr error
	err = raw.Control(func(fd uintptr) {
		actual, optionErr = unix.GetsockoptInt(int(fd), unix.SOL_UDP, unix.UDP_GRO)
	})
	require.NoError(t, err)
	require.NoError(t, optionErr)
	return actual != 0
}

func groTestControl(size uint32, bodyLen int) []byte {
	b := make([]byte, unix.CmsgSpace(bodyLen))
	h := (*unix.Cmsghdr)(unsafe.Pointer(&b[0]))
	h.Level = unix.SOL_UDP
	h.Type = unix.UDP_GRO
	h.SetLen(unix.CmsgLen(bodyLen))
	if bodyLen >= 4 {
		binary.NativeEndian.PutUint32(b[unix.CmsgSpace(0):], size)
	}
	return b
}

func TestGROSegmentSizeRejectsMalformedAndImpossibleMetadata(t *testing.T) {
	tests := []struct {
		name      string
		oob       []byte
		payload   int
		wantSize  int
		wantValid bool
	}{
		{name: "ordinary datagram", payload: 17, wantSize: 17, wantValid: true},
		{name: "zero length datagram", payload: 0, wantSize: 0, wantValid: true},
		{name: "valid segment", oob: groTestControl(8, 4), payload: 19, wantSize: 8, wantValid: true},
		{name: "truncated header", oob: []byte{1, 2, 3}, payload: 19},
		{name: "short gro body", oob: groTestControl(8, 3), payload: 19},
		{name: "zero segment", oob: groTestControl(0, 4), payload: 19},
		{name: "segment exceeds payload", oob: groTestControl(20, 4), payload: 19},
		{name: "segment exceeds max packet", oob: groTestControl(uint32(protocol.MaxPacketBufferSize+1), 4), payload: protocol.MaxPacketBufferSize + 2},
	}
	duplicate := append(groTestControl(8, 4), groTestControl(8, 4)...)
	tests = append(tests, struct {
		name              string
		oob               []byte
		payload, wantSize int
		wantValid         bool
	}{name: "duplicate gro metadata", oob: duplicate, payload: 19})
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			size, ok := groSegmentSize(tt.oob, tt.payload)
			require.Equal(t, tt.wantValid, ok)
			if tt.wantValid {
				require.Equal(t, tt.wantSize, size)
			}
		})
	}
}

func TestGROOptInRequiresCallerEnabledSocketAndIsDisabledByDefault(t *testing.T) {
	udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer udp.Close()
	if !setTestUDPGRO(t, udp, false) {
		t.Skip("kernel UDP_GRO option is unavailable")
	}
	t.Setenv("QUIC_GO_ENABLE_UDP_GRO_RX", "")
	wrapped, err := wrapConn(udp, true)
	require.NoError(t, err)
	_, enabledByDefault := wrapped.(*groConn)
	require.False(t, enabledByDefault)

	t.Setenv("QUIC_GO_ENABLE_UDP_GRO_RX", "1")
	wrapped, err = wrapConn(udp, true)
	require.NoError(t, err)
	_, enabledWithoutSocketOpt := wrapped.(*groConn)
	require.False(t, enabledWithoutSocketOpt, "quic-go must not change caller-owned UDP_GRO option")
	require.False(t, testUDPGROEnabled(t, udp), "wrapper unexpectedly enabled UDP_GRO")

	if !setTestUDPGRO(t, udp, true) {
		t.Skip("kernel does not support caller enabling UDP_GRO")
	}
	wrapped, err = wrapConn(udp, true)
	require.NoError(t, err)
	_, enabledWithCallerOption := wrapped.(*groConn)
	require.True(t, enabledWithCallerOption)
}

func TestGROLoopbackOrdinaryZeroLengthAndDeadline(t *testing.T) {
	receiver, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer receiver.Close()
	if !setTestUDPGRO(t, receiver, true) {
		t.Skip("kernel UDP_GRO is unavailable")
	}
	t.Setenv("QUIC_GO_ENABLE_UDP_GRO_RX", "1")
	wrapped, err := wrapConn(receiver, true)
	require.NoError(t, err)
	gro, ok := wrapped.(*groConn)
	require.True(t, ok)
	sender, err := net.DialUDP("udp4", nil, receiver.LocalAddr().(*net.UDPAddr))
	require.NoError(t, err)
	defer sender.Close()

	ordinary := []byte("ordinary-loopback")
	_, err = sender.Write(ordinary)
	require.NoError(t, err)
	require.NoError(t, receiver.SetReadDeadline(time.Now().Add(time.Second)))
	before := time.Now()
	p, err := gro.ReadPacket()
	require.NoError(t, err)
	require.Equal(t, ordinary, p.data)
	require.Equal(t, sender.LocalAddr().(*net.UDPAddr), p.remoteAddr)
	require.False(t, p.rcvTime.ToTime().Before(before.Add(-time.Millisecond)))
	require.False(t, p.rcvTime.ToTime().IsZero())
	p.buffer.Release()

	n, err := sender.Write(nil)
	require.NoError(t, err)
	require.Zero(t, n)
	p, err = gro.ReadPacket()
	require.NoError(t, err)
	require.Empty(t, p.data)
	require.NotNil(t, p.buffer, "zero-length datagrams still own a packet buffer")
	p.buffer.Release()

	require.NoError(t, receiver.SetReadDeadline(time.Now().Add(40*time.Millisecond)))
	_, err = gro.ReadPacket()
	require.Error(t, err)
	ne, ok := err.(net.Error)
	require.True(t, ok && ne.Timeout(), "deadline should terminate receive, got %v", err)
}

func TestGROLoopbackGSOThreeDatagramsWithShortFinalSegment(t *testing.T) {
	receiver, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer receiver.Close()
	if !setTestUDPGRO(t, receiver, true) {
		t.Skip("kernel UDP_GRO is unavailable")
	}
	t.Setenv("QUIC_GO_ENABLE_UDP_GRO_RX", "1")
	wrapped, err := wrapConn(receiver, true)
	require.NoError(t, err)
	gro, ok := wrapped.(*groConn)
	require.True(t, ok)

	sender, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer sender.Close()
	raw, err := sender.SyscallConn()
	require.NoError(t, err)
	if !isGSOEnabled(raw) {
		t.Skip("kernel UDP_SEGMENT is unavailable")
	}
	const segmentSize = 32
	parts := [][]byte{bytes.Repeat([]byte{0x31}, segmentSize), bytes.Repeat([]byte{0x52}, segmentSize), bytes.Repeat([]byte{0x73}, 11)}
	payload := bytes.Join(parts, nil)
	control := appendUDPSegmentSizeMsg(nil, segmentSize)
	started := time.Now()
	n, _, err := sender.WriteMsgUDP(payload, control, receiver.LocalAddr().(*net.UDPAddr))
	if err != nil {
		if isGSOError(err) || errors.Is(err, unix.EOPNOTSUPP) {
			t.Skipf("loopback device doesn't support UDP_SEGMENT: %v", err)
		}
		require.NoError(t, err)
	}
	require.Equal(t, len(payload), n)
	require.NoError(t, receiver.SetReadDeadline(time.Now().Add(time.Second)))
	var got [][]byte
	var receivedAt []time.Time
	for i := range len(parts) {
		p, err := gro.ReadPacket()
		require.NoError(t, err)
		if i == 0 {
			t.Logf("native_gro_coalesced=%t first_read_remaining_bytes=%d", len(gro.remaining) > 0, len(gro.remaining))
		}
		got = append(got, bytes.Clone(p.data))
		receivedAt = append(receivedAt, p.rcvTime.ToTime())
		p.buffer.Release()
	}
	require.Equal(t, parts, got)
	require.Equal(t, len(parts), len(got))
	var appReceived int
	for _, part := range got {
		appReceived += len(part)
	}
	require.Equal(t, len(payload), appReceived)
	for _, ts := range receivedAt {
		require.False(t, ts.Before(started.Add(-time.Millisecond)))
		require.False(t, ts.IsZero())
	}
	require.True(t, !receivedAt[1].Before(receivedAt[0]) && !receivedAt[2].Before(receivedAt[1]), "receive metadata must be ordered: %v", receivedAt)
}

func TestGROAggregateSplitsFullAndShortFinalDatagrams(t *testing.T) {
	segments := [][]byte{bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32), bytes.Repeat([]byte{3}, 11)}
	aggregate := bytes.Join(segments, nil)
	c := &groConn{remaining: aggregate, segmentSize: 32, remote: netip.MustParseAddrPort("127.0.0.1:1234"), metadata: receivedPacket{rcvTime: monotime.Now()}}
	for i, want := range segments {
		p := c.nextPacket()
		require.Equal(t, want, p.data)
		require.Equal(t, netip.MustParseAddrPort("127.0.0.1:1234"), p.remoteAddr.(*net.UDPAddr).AddrPort())
		require.False(t, p.rcvTime.ToTime().IsZero())
		require.Equal(t, len(aggregate)-len(bytes.Join(segments[:i+1], nil)), len(c.remaining))
		p.buffer.Release()
	}
	require.Empty(t, c.remaining)
}

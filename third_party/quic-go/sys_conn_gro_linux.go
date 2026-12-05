//go:build linux

package quic

import (
	"encoding/binary"
	"net"
	"net/netip"
	"os"

	"golang.org/x/sys/unix"

	"github.com/apernet/quic-go/internal/monotime"
	"github.com/apernet/quic-go/internal/protocol"
)

// groConn is read by the transport's single receive loop. An aggregate stays
// here until each UDP datagram has been copied into its own packetBuffer.
type groConn struct {
	rawConn
	udp *net.UDPConn

	payload [64 << 10]byte
	oob     [oobBufferSize]byte

	remaining   []byte
	segmentSize int
	remote      netip.AddrPort
	metadata    receivedPacket
}

func maybeWrapGRO(c OOBCapablePacketConn, wrapped rawConn) rawConn {
	udp, ok := c.(*net.UDPConn)
	if !ok || os.Getenv("QUIC_GO_ENABLE_UDP_GRO_RX") != "1" {
		return wrapped
	}
	raw, err := udp.SyscallConn()
	if err != nil {
		return wrapped
	}
	// The caller owns UDP_GRO: the socket may outlive this Transport.
	var enabled bool
	if err := raw.Control(func(fd uintptr) {
		value, err := unix.GetsockoptInt(int(fd), unix.SOL_UDP, unix.UDP_GRO)
		enabled = err == nil && value > 0
	}); err != nil || !enabled {
		return wrapped
	}
	return &groConn{rawConn: wrapped, udp: udp}
}

func (c *groConn) ReadPacket() (receivedPacket, error) {
	if len(c.remaining) > 0 {
		return c.nextPacket(), nil
	}
	for {
		n, nn, flags, remote, err := c.udp.ReadMsgUDPAddrPort(c.payload[:], c.oob[:])
		if err != nil {
			return receivedPacket{}, err
		}
		if flags&(unix.MSG_TRUNC|unix.MSG_CTRUNC) != 0 {
			continue
		}
		control := c.oob[:nn]
		size, ok := groSegmentSize(control, n)
		if !ok {
			continue
		}
		meta := receivedPacket{rcvTime: monotime.Now()}
		if err := parsePacketOOB(&meta, control); err != nil {
			continue
		}
		c.remaining = c.payload[:n]
		c.segmentSize = size
		c.remote = remote
		c.metadata = meta
		return c.nextPacket(), nil
	}
}

func (c *groConn) nextPacket() receivedPacket {
	n := min(c.segmentSize, len(c.remaining))
	p := c.metadata
	p.remoteAddr = net.UDPAddrFromAddrPort(c.remote)
	p.buffer = getPacketBuffer()
	p.buffer.Data = append(p.buffer.Data, c.remaining[:n]...)
	p.data = p.buffer.Data
	c.remaining = c.remaining[n:]
	return p
}

// groSegmentSize validates the control chain before any part of an aggregate
// is delivered. Without a UDP_GRO cmsg the payload is a single UDP datagram.
func groSegmentSize(oob []byte, payloadLen int) (int, bool) {
	size := payloadLen
	var found bool
	for len(oob) > 0 {
		if len(oob) < unix.CmsgLen(0) {
			return 0, false
		}
		hdr, body, rest, err := unix.ParseOneSocketControlMessage(oob)
		if err != nil {
			return 0, false
		}
		if hdr.Level == unix.SOL_UDP && hdr.Type == unix.UDP_GRO {
			// udp_cmsg_recv emits a native int, unlike UDP_SEGMENT's uint16.
			if found || len(body) != 4 {
				return 0, false
			}
			value := binary.NativeEndian.Uint32(body)
			if value == 0 || value > protocol.MaxPacketBufferSize || int(value) > payloadLen {
				return 0, false
			}
			size = int(value)
			found = true
		}
		oob = rest
	}
	return size, size <= protocol.MaxPacketBufferSize
}

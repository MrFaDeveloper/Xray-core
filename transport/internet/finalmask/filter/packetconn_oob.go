//go:build darwin || linux || freebsd

package filter

import (
	"net"
	"syscall"

	"github.com/xtls/xray-core/common/platform"
	"golang.org/x/net/ipv4"
)

func newServerPacketConn(conn net.PacketConn, f *filter) net.PacketConn {
	base := packetConn{PacketConn: conn, filter: f}
	udp, ok := conn.(*net.UDPConn)
	if !ok || udp == nil || platform.NewEnvFlag("xray.finalmask.filter.udpoob").GetValueAsInt(0) != 1 {
		return &base
	}
	return &udpPacketConn{packetConn: base, udp: udp, batch: ipv4.NewPacketConn(udp)}
}

// Keep the socket in a named field so its unfiltered read methods are not promoted.
type udpPacketConn struct {
	packetConn
	udp   *net.UDPConn
	batch *ipv4.PacketConn
}

func (c *udpPacketConn) ReadMsgUDP(b, oob []byte) (int, int, int, *net.UDPAddr, error) {
	for {
		n, nn, flags, addr, err := c.udp.ReadMsgUDP(b, oob)
		if !c.filter.rejects(addr) {
			return n, nn, flags, addr, err
		}
		if err != nil {
			return 0, 0, 0, nil, err
		}
	}
}

func (c *udpPacketConn) ReadBatch(messages []ipv4.Message, flags int) (int, error) {
	if len(messages) == 0 {
		return 0, nil
	}
	// QUIC tracks buffer ownership by slot. Reuse slot zero for every rejected
	// packet so an accepted packet stays paired with its caller-owned buffer.
	slot := messages[:1]
	m := &slot[0]
	m.N, m.NN, m.Flags, m.Addr = 0, 0, 0, nil
	for {
		n, err := c.batch.ReadBatch(slot, flags)
		if n <= 0 {
			return 0, err
		}
		if !c.filter.rejects(m.Addr) {
			return n, err
		}
		m.N, m.NN, m.Flags, m.Addr = 0, 0, 0, nil
		if err != nil {
			return 0, err
		}
		if flags&syscall.MSG_PEEK != 0 {
			// The denied datagram is still queued; retrying the peek would spin.
			return 0, syscall.EACCES
		}
	}
}

func (c *udpPacketConn) WriteMsgUDP(b, oob []byte, addr *net.UDPAddr) (int, int, error) {
	return c.udp.WriteMsgUDP(b, oob, addr)
}

func (c *udpPacketConn) SyscallConn() (syscall.RawConn, error) {
	return c.udp.SyscallConn()
}

func (c *udpPacketConn) SetReadBuffer(size int) error {
	return c.udp.SetReadBuffer(size)
}

func (c *udpPacketConn) SetWriteBuffer(size int) error {
	return c.udp.SetWriteBuffer(size)
}

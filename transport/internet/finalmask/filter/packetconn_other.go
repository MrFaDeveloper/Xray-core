//go:build !darwin && !linux && !freebsd

package filter

import "net"

// These targets use QUIC's basic PacketConn reader.
func newServerPacketConn(conn net.PacketConn, f *filter) net.PacketConn {
	return &packetConn{PacketConn: conn, filter: f}
}

//go:build !linux

package quic

func maybeWrapGRO(_ OOBCapablePacketConn, wrapped rawConn) rawConn { return wrapped }

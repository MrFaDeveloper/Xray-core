package quic

import (
	"testing"

	"github.com/apernet/quic-go/internal/handshake"
	"github.com/apernet/quic-go/internal/protocol"
	"github.com/apernet/quic-go/internal/wire"
	"go.uber.org/mock/gomock"

	"github.com/stretchr/testify/require"
)

func TestHandleOnePacketMalformedHeaderReleasesUndelegatedBuffer(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	tc := newClientTestConnection(t, mockCtrl, nil, false)
	packet := receivedPacket{data: []byte{0xc0}, buffer: getPacketBuffer()}

	processed, err := tc.conn.handleOnePacket(packet, 0)
	require.NoError(t, err)
	require.False(t, processed)
	require.Zero(t, packet.buffer.refCount)
}

func TestHandleOnePacketDownstreamErrorReleasesDecrementedBuffer(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	unpacker := NewMockUnpacker(mockCtrl)
	tc := newServerTestConnection(t, mockCtrl, nil, false, connectionOptUnpacker(unpacker))
	packet := getShortHeaderPacket(t, tc.remoteAddr, tc.srcConnID, 0x42, nil)
	unpacker.EXPECT().UnpackShortHeader(gomock.Any(), gomock.Any()).Return(
		protocol.PacketNumber(0), protocol.PacketNumberLen(0), protocol.KeyPhaseBit(0), nil, wire.ErrInvalidReservedBits,
	)

	processed, err := tc.conn.handleOnePacket(packet, 0)
	require.Error(t, err)
	require.False(t, processed)
	require.Zero(t, packet.buffer.refCount)
}

func TestHandleOnePacketRetainsUndecryptableLease(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	unpacker := NewMockUnpacker(mockCtrl)
	tc := newServerTestConnection(t, mockCtrl, nil, false, connectionOptUnpacker(unpacker))
	hdr := &wire.ExtendedHeader{
		Header: wire.Header{
			Type:             protocol.PacketTypeHandshake,
			DestConnectionID: tc.srcConnID,
			SrcConnectionID:  tc.destConnID,
			Length:           1,
			Version:          protocol.Version1,
		},
		PacketNumberLen: protocol.PacketNumberLen1,
		PacketNumber:    1,
	}
	packet := getLongHeaderPacket(t, tc.remoteAddr, hdr, []byte{0})
	unpacker.EXPECT().UnpackLongHeader(gomock.Any(), gomock.Any()).Return(nil, handshake.ErrKeysNotYetAvailable)

	processed, err := tc.conn.handleOnePacket(packet, 0)
	require.NoError(t, err)
	require.False(t, processed)
	require.Len(t, tc.conn.undecryptablePackets, 1)
	require.Same(t, packet.buffer, tc.conn.undecryptablePackets[0].buffer)
	require.Equal(t, 1, packet.buffer.refCount)

	// The undecryptable queue owns this lease; release it as its consumer would.
	queued := tc.conn.undecryptablePackets[0].receivedPacket
	tc.conn.undecryptablePackets = nil
	queued.buffer.Release()
	require.Zero(t, packet.buffer.refCount)
}

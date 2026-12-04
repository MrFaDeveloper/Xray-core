package quic

import (
	"errors"
	"testing"
	"time"

	"github.com/apernet/quic-go/internal/handshake"
	"github.com/apernet/quic-go/internal/mocks"
	"github.com/apernet/quic-go/internal/protocol"
	"github.com/apernet/quic-go/internal/qerr"
	"github.com/apernet/quic-go/internal/wire"
	"github.com/apernet/quic-go/qlog"
	"github.com/apernet/quic-go/qlogwriter"
	"github.com/apernet/quic-go/testutils/events"
	"go.uber.org/mock/gomock"

	"github.com/stretchr/testify/require"
)

func TestConnRunEarlyHandshakeFailureReleasesPendingAndReadyLeases(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	cs := mocks.NewMockCryptoSetup(mockCtrl)
	tc := newServerTestConnection(t, mockCtrl, nil, false, connectionOptCryptoSetup(cs))

	cause := errors.New("test handshake start failure")
	pending := getPacketBuffer()
	ready := getPacketBuffer()
	tc.conn.undecryptablePackets = []receivedPacketWithChecksum{{receivedPacket: receivedPacket{buffer: pending}}}
	tc.conn.undecryptablePacketsToProcess = []receivedPacketWithChecksum{{receivedPacket: receivedPacket{buffer: ready}}}
	cs.EXPECT().StartHandshake(gomock.Any()).Return(cause)

	err := tc.conn.run()
	require.ErrorIs(t, err, cause)
	require.Zero(t, pending.refCount, "early run exit must release the pending queue lease")
	require.Zero(t, ready.refCount, "early run exit must release the ready queue lease")
	require.Nil(t, tc.conn.undecryptablePackets)
	require.Nil(t, tc.conn.undecryptablePacketsToProcess)
}

func TestConnHandlePacketAfterRunReleasesLateLease(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	cs := mocks.NewMockCryptoSetup(mockCtrl)
	tc := newServerTestConnection(t, mockCtrl, nil, false, connectionOptCryptoSetup(cs))

	preTerminal := getPacketBuffer()
	preTerminal.Split() // Keep a sentinel reference so the buffer cannot return to the pool before assertions.
	late := getPacketBuffer()
	late.Split() // The handler owns one lease; the test sentinel keeps the object stable.
	t.Cleanup(func() {
		// Baseline leaves the late packet queued. Drain any remaining queue lease,
		// then release the two test sentinels without depending on pool state.
		tc.conn.receivedPacketMx.Lock()
		for !tc.conn.receivedPackets.Empty() {
			packet := tc.conn.receivedPackets.PopFront()
			packet.buffer.Decrement()
			packet.buffer.MaybeRelease()
		}
		tc.conn.receivedPacketMx.Unlock()
		for _, buffer := range []*packetBuffer{preTerminal, late} {
			// If an assertion stopped the test before a packet was handed off,
			// release its still-test-owned initial lease before the sentinel.
			for buffer.refCount > 1 {
				buffer.Decrement()
			}
			if buffer.refCount > 0 {
				buffer.Release()
			}
		}
	})

	tc.conn.handlePacket(receivedPacket{buffer: preTerminal})
	require.Equal(t, 1, tc.conn.receivedPackets.Len(), "the pre-terminal packet must enter the queue")
	require.Equal(t, 2, preTerminal.refCount, "queue lease plus test sentinel must be held")

	cause := errors.New("test handshake start failure")
	cs.EXPECT().StartHandshake(gomock.Any()).Return(cause)
	require.ErrorIs(t, tc.conn.run(), cause)
	require.True(t, tc.conn.receivedPackets.Empty(), "run must drain the pre-terminal packet")
	require.Equal(t, 1, preTerminal.refCount, "terminal drain must release exactly the queue lease")

	// This is the server handler's captured Conn pointer arriving after run's
	// final drain. The late packet must not be re-queued on a dead reader.
	lateConn := tc.conn
	lateConn.handlePacket(receivedPacket{buffer: late})
	require.Equal(t, 1, late.refCount, "late packet must release exactly its queue lease")
	require.True(t, lateConn.receivedPackets.Empty(), "late packet must not remain queued after run exits")
}

func TestConnRunFatalReplayReleasesUntouchedSuffix(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	unpacker := NewMockUnpacker(mockCtrl)
	cs := mocks.NewMockCryptoSetup(mockCtrl)
	tc := newServerTestConnection(t, mockCtrl, nil, false,
		connectionOptUnpacker(unpacker), connectionOptCryptoSetup(cs),
	)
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
	first := getLongHeaderPacket(t, tc.remoteAddr, hdr, []byte{1})
	fatal := getLongHeaderPacket(t, tc.remoteAddr, hdr, []byte{2})
	untouched := getLongHeaderPacket(t, tc.remoteAddr, hdr, []byte{3})
	tc.conn.undecryptablePacketsToProcess = []receivedPacketWithChecksum{
		{receivedPacket: first},
		{receivedPacket: fatal},
		{receivedPacket: untouched},
	}

	cs.EXPECT().StartHandshake(gomock.Any())
	cs.EXPECT().NextEvent().Return(handshake.Event{Kind: handshake.EventNoEvent})
	unpacker.EXPECT().UnpackLongHeader(gomock.Any(), gomock.Any()).Return(nil, handshake.ErrKeysNotYetAvailable)
	var prefixWasQueuedBeforeFatal bool
	unpacker.EXPECT().UnpackLongHeader(gomock.Any(), gomock.Any()).DoAndReturn(
		func(*wire.Header, []byte) (*unpackedPacket, error) {
			prefixWasQueuedBeforeFatal = len(tc.conn.undecryptablePackets) == 1 &&
				tc.conn.undecryptablePackets[0].buffer == first.buffer && first.buffer.refCount == 1
			return nil, wire.ErrInvalidReservedBits
		},
	)
	cs.EXPECT().Close()
	tc.packer.EXPECT().PackConnectionClose(gomock.Any(), gomock.Any(), protocol.Version1).Return(&coalescedPacket{buffer: getPacketBuffer()}, nil)
	tc.sendConn.EXPECT().Write(gomock.Any(), gomock.Any(), gomock.Any())
	tc.connRunner.EXPECT().ReplaceWithClosed(gomock.Any(), gomock.Any(), gomock.Any())

	errChan := make(chan error, 1)
	go func() { errChan <- tc.conn.run() }()
	select {
	case err := <-errChan:
		require.ErrorIs(t, err, &qerr.TransportError{ErrorCode: qerr.ProtocolViolation})
	case <-time.After(time.Second):
		t.Fatal("connection run did not stop after the fatal replay packet")
	}

	require.True(t, prefixWasQueuedBeforeFatal, "the successfully visited prefix should remain owned by pending before terminal cleanup")
	require.Zero(t, first.buffer.refCount, "processed prefix retained a lease after being re-queued")
	require.Zero(t, fatal.buffer.refCount, "fatal packet lease was not released")
	require.Zero(t, untouched.buffer.refCount, "fatal replay must release the untouched queue suffix")
	require.Nil(t, tc.conn.undecryptablePackets)
	require.Nil(t, tc.conn.undecryptablePacketsToProcess)
}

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

func TestHandleOnePacketQueuesLongHeaderInLastFreeSlot(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	unpacker := NewMockUnpacker(mockCtrl)
	var eventRecorder events.Recorder
	tc := newServerTestConnection(t, mockCtrl, nil, false,
		connectionOptUnpacker(unpacker), connectionOptTracer(&eventRecorder),
	)
	tc.conn.undecryptablePackets = make([]receivedPacketWithChecksum, protocol.MaxUndecryptablePackets-1)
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
	_, packetData, _, err := wire.ParsePacket(packet.data)
	require.NoError(t, err)
	checksum := qlog.CalculateDatagramPayloadChecksum(packet.data)
	unpacker.EXPECT().UnpackLongHeader(gomock.Any(), gomock.Any()).Return(nil, handshake.ErrKeysNotYetAvailable)

	processed, err := tc.conn.handleOnePacket(packet, checksum)
	require.NoError(t, err)
	require.False(t, processed)
	require.Len(t, tc.conn.undecryptablePackets, protocol.MaxUndecryptablePackets)
	queued := tc.conn.undecryptablePackets[len(tc.conn.undecryptablePackets)-1]
	require.Same(t, packet.buffer, queued.buffer)
	require.Equal(t, 1, packet.buffer.refCount, "the queue must retain the packet's single lease")
	require.Equal(t, []qlogwriter.Event{
		qlog.PacketBuffered{
			Header: qlog.PacketHeader{
				PacketType:   qlog.PacketTypeHandshake,
				PacketNumber: protocol.InvalidPacketNumber,
			},
			Raw:                     qlog.RawInfo{Length: len(packetData)},
			DatagramPayloadChecksum: checksum,
		},
	}, eventRecorder.Events(qlog.PacketBuffered{}))

	tc.conn.undecryptablePackets = nil
	queued.buffer.Release()
	require.Zero(t, packet.buffer.refCount)
}

func TestHandleOnePacketRejectsShortHeaderWhenUndecryptableQueueIsFull(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	unpacker := NewMockUnpacker(mockCtrl)
	var eventRecorder events.Recorder
	tc := newServerTestConnection(t, mockCtrl, nil, false,
		connectionOptUnpacker(unpacker), connectionOptTracer(&eventRecorder),
	)
	tc.conn.undecryptablePackets = make([]receivedPacketWithChecksum, protocol.MaxUndecryptablePackets)
	packet := getShortHeaderPacket(t, tc.remoteAddr, tc.srcConnID, 0x42, nil)
	checksum := qlog.CalculateDatagramPayloadChecksum(packet.data)
	unpacker.EXPECT().UnpackShortHeader(gomock.Any(), gomock.Any()).Return(
		protocol.PacketNumber(0), protocol.PacketNumberLen(0), protocol.KeyPhaseBit(0), nil, handshake.ErrKeysNotYetAvailable,
	)

	processed, err := tc.conn.handleOnePacket(packet, checksum)
	require.NoError(t, err)
	require.False(t, processed)
	require.Len(t, tc.conn.undecryptablePackets, protocol.MaxUndecryptablePackets)
	require.Zero(t, packet.buffer.refCount, "a rejected packet must return its only lease once")
	require.Equal(t, []qlogwriter.Event{
		qlog.PacketDropped{
			Header: qlog.PacketHeader{
				PacketType:   qlog.PacketType1RTT,
				PacketNumber: protocol.InvalidPacketNumber,
			},
			Raw:                     qlog.RawInfo{Length: int(packet.Size())},
			DatagramPayloadChecksum: checksum,
			Trigger:                 qlog.PacketDropDOSPrevention,
		},
	}, eventRecorder.Events(qlog.PacketDropped{}))
}

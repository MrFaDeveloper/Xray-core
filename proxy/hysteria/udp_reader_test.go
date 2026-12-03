package hysteria

import (
	"bytes"
	"io"
	"testing"
)

type udpPacketSequence [][]byte

func (packets *udpPacketSequence) Read(p []byte) (int, error) {
	if len(*packets) == 0 {
		return 0, io.EOF
	}
	n := copy(p, (*packets)[0])
	*packets = (*packets)[1:]
	return n, nil
}

func TestUDPReaderScratchPreservesFragments(t *testing.T) {
	const addr = "127.0.0.1:53"
	payloads := [][]byte{
		bytes.Repeat([]byte{0x11}, 96),
		append(bytes.Repeat([]byte{0x22}, 1100), bytes.Repeat([]byte{0x33}, 300)...),
		append(bytes.Repeat([]byte{0x44}, 1100), bytes.Repeat([]byte{0x55}, 300)...),
		bytes.Repeat([]byte{0x66}, 96),
	}

	var packets udpPacketSequence
	for i, payload := range payloads {
		msg := UDPMessage{PacketID: uint16(i + 1), FragCount: 1, Addr: addr, Data: payload}
		for _, fragment := range FragUDPMessage(&msg, 1197) {
			wire := make([]byte, fragment.Size())
			n := fragment.Serialize(wire)
			if n != len(wire) {
				t.Fatalf("Serialize: got %d bytes, want %d", n, len(wire))
			}
			packets = append(packets, wire)
		}
	}

	reader := UDPReader{reader: &packets, df: &Defragger{}, packet: new([udpReadBufferSize]byte)}
	output := make([]byte, 1500)
	for i, want := range payloads {
		n, destination, err := reader.ReadFrom(output)
		if err != nil {
			t.Fatalf("packet %d: %v", i, err)
		}
		if destination.NetAddr() != addr || !bytes.Equal(output[:n], want) {
			t.Fatalf("packet %d: got destination %v and %d bytes", i, destination, n)
		}
	}
}

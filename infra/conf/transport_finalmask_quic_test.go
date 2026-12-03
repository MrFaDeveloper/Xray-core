package conf

import (
	"testing"

	"github.com/xtls/xray-core/transport/internet"
)

func TestQuicServerInitialPacketSize(t *testing.T) {
	for _, size := range []uint32{0, 1200, 1232, 1252, 1280} {
		msg, err := (&QuicParamsConfig{ServerInitialPacketSize: size}).Build()
		if err != nil || msg.(*internet.QuicParams).ServerInitialPacketSize != size {
			t.Fatalf("size %d: config=%v, error=%v", size, msg, err)
		}
	}
	for _, size := range []uint32{1199, 1281, 65536} {
		if _, err := (&QuicParamsConfig{ServerInitialPacketSize: size}).Build(); err == nil {
			t.Fatalf("out-of-range size %d was accepted", size)
		}
	}
}

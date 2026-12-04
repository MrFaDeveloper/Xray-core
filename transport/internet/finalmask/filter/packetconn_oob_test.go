//go:build darwin || linux || freebsd

package filter

import (
	"errors"
	"net"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/geodata"
	"golang.org/x/net/ipv4"
)

func TestFilteredUDPOOBPathPreservesACLMetadataAndDeadlines(t *testing.T) {
	t.Setenv("XRAY_FINALMASK_FILTER_UDPOOB", "1")

	server := listenUDPOn(t, "127.0.0.1")
	defer server.Close()
	serverIP := ipv4.NewPacketConn(server)
	if err := serverIP.SetControlMessage(ipv4.FlagTTL, true); err != nil {
		t.Fatal(err)
	}

	f := &filter{allowed: &scriptedIPMatcher{matches: []bool{false, true, false, true, true}}}
	filtered := newServerPacketConn(server, f)
	reader, ok := filtered.(interface {
		ReadMsgUDP([]byte, []byte) (int, int, int, *net.UDPAddr, error)
	})
	if !ok {
		t.Fatal("opt-in UDP wrapper did not expose ReadMsgUDP")
	}
	batch, ok := filtered.(interface {
		ReadBatch([]ipv4.Message, int) (int, error)
	})
	if !ok {
		t.Fatal("opt-in UDP wrapper did not expose ReadBatch")
	}

	allowed := listenUDPOn(t, "127.0.0.1")
	defer allowed.Close()
	allowedIP := ipv4.NewPacketConn(allowed)

	if _, err := allowed.WriteToUDP([]byte("denied"), server.LocalAddr().(*net.UDPAddr)); err != nil {
		t.Fatal(err)
	}
	if _, err := allowedIP.WriteTo([]byte("accepted"), &ipv4.ControlMessage{TTL: 47}, server.LocalAddr()); err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, 64)
	oob := make([]byte, 128)
	if err := filtered.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	n, nn, _, source, err := reader.ReadMsgUDP(payload, oob)
	if err != nil || n != len("accepted") || string(payload[:n]) != "accepted" || source == nil || !source.IP.Equal(net.ParseIP("127.0.0.1")) {
		t.Fatalf("ReadMsgUDP returned denied or changed data: n=%d source=%v err=%v", n, source, err)
	}
	var received ipv4.ControlMessage
	if nn == 0 || received.Parse(oob[:nn]) != nil || received.TTL <= 0 {
		t.Fatalf("ReadMsgUDP did not preserve TTL OOB metadata: nn=%d ttl=%d", nn, received.TTL)
	}

	if _, err := allowed.WriteToUDP([]byte("discarded"), server.LocalAddr().(*net.UDPAddr)); err != nil {
		t.Fatal(err)
	}
	if _, err := allowedIP.WriteTo([]byte("batch-ok"), &ipv4.ControlMessage{TTL: 41}, server.LocalAddr()); err != nil {
		t.Fatal(err)
	}
	batchPayload := make([]byte, 64)
	batchOOB := make([]byte, 128)
	otherSlot := []byte("untouched")
	messages := []ipv4.Message{
		{Buffers: [][]byte{batchPayload}, OOB: batchOOB},
		{Buffers: [][]byte{otherSlot}, Addr: &net.UDPAddr{Port: 9}, N: 9},
	}
	nmsg, err := batch.ReadBatch(messages, 0)
	if err != nil || nmsg != 1 || string(batchPayload[:messages[0].N]) != "batch-ok" || messages[0].Addr == nil || !messages[0].Addr.(*net.UDPAddr).IP.Equal(net.ParseIP("127.0.0.1")) {
		t.Fatalf("ReadBatch returned denied or changed packet: n=%d msg=%+v err=%v", nmsg, messages[0], err)
	}
	if messages[0].NN == 0 || received.Parse(messages[0].OOB[:messages[0].NN]) != nil || received.TTL <= 0 {
		t.Fatalf("ReadBatch did not preserve TTL OOB metadata: nn=%d ttl=%d", messages[0].NN, received.TTL)
	}
	if string(otherSlot) != "untouched" || messages[1].Addr == nil || messages[1].N != 9 {
		t.Fatal("ReadBatch changed a caller-owned slot beyond slot zero")
	}

	receiver := listenUDPOn(t, "127.0.0.1")
	defer receiver.Close()
	if err := ipv4.NewPacketConn(receiver).SetControlMessage(ipv4.FlagTTL, true); err != nil {
		t.Fatal(err)
	}
	writer, ok := filtered.(interface {
		WriteMsgUDP([]byte, []byte, *net.UDPAddr) (int, int, error)
	})
	if !ok {
		t.Fatal("opt-in UDP wrapper did not expose WriteMsgUDP")
	}
	writeOOB := (&ipv4.ControlMessage{TTL: 39}).Marshal()
	wn, wnn, err := writer.WriteMsgUDP([]byte("reply"), writeOOB, receiver.LocalAddr().(*net.UDPAddr))
	if err != nil || wn != len("reply") || wnn != len(writeOOB) {
		t.Fatalf("WriteMsgUDP changed payload/OOB lengths: n=%d oobn=%d err=%v", wn, wnn, err)
	}
	reply := make([]byte, 32)
	replyOOB := make([]byte, 128)
	if err := receiver.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	rn, rnn, _, _, err := receiver.ReadMsgUDP(reply, replyOOB)
	if err != nil || string(reply[:rn]) != "reply" || rnn == 0 {
		t.Fatalf("WriteMsgUDP did not preserve payload and OOB: n=%d oobn=%d err=%v", rn, rnn, err)
	}
	received = ipv4.ControlMessage{}
	if received.Parse(replyOOB[:rnn]) != nil || received.TTL <= 0 {
		t.Fatalf("WriteMsgUDP did not preserve parseable TTL metadata: %d", received.TTL)
	}

	if _, err := allowed.WriteToUDP([]byte{}, server.LocalAddr().(*net.UDPAddr)); err != nil {
		t.Fatal(err)
	}
	n, _, _, source, err = reader.ReadMsgUDP(payload, oob)
	if err != nil || n != 0 || source == nil || !source.IP.Equal(net.ParseIP("127.0.0.1")) {
		t.Fatalf("zero-length allowed datagram was lost: n=%d source=%v err=%v", n, source, err)
	}

	if err := filtered.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	_, _, _, _, err = reader.ReadMsgUDP(payload, oob)
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("read deadline was not preserved: %v", err)
	}
}

func TestFilteredUDPOOBPathFallsBackForNonUDPAndDefault(t *testing.T) {
	rules, err := geodata.ParseIPRules([]string{"127.0.0.1/32"})
	if err != nil {
		t.Fatal(err)
	}
	f, err := (&Config{AllowedSourceIps: rules}).buildFilter()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("XRAY_FINALMASK_FILTER_UDPOOB", "1")
	wrapped := newServerPacketConn(new(testPacketConn), f)
	if _, ok := wrapped.(interface {
		ReadMsgUDP([]byte, []byte) (int, int, int, *net.UDPAddr, error)
	}); ok {
		t.Fatal("non-UDP PacketConn unexpectedly gained UDP OOB methods")
	}

	t.Setenv("XRAY_FINALMASK_FILTER_UDPOOB", "")
	udp := listenUDPOn(t, "127.0.0.1")
	defer udp.Close()
	wrapped = newServerPacketConn(udp, f)
	if _, ok := wrapped.(interface {
		ReadMsgUDP([]byte, []byte) (int, int, int, *net.UDPAddr, error)
	}); ok {
		t.Fatal("default-off wrapper unexpectedly gained UDP OOB methods")
	}
}

func listenUDPOn(t *testing.T, ip string) *net.UDPConn {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP(ip)})
	if err != nil {
		t.Fatal(err)
	}
	return conn
}

type scriptedIPMatcher struct {
	geodata.IPMatcher
	matches []bool
	index   int
}

func (m *scriptedIPMatcher) Match(net.IP) bool {
	if m.index >= len(m.matches) {
		return true
	}
	matched := m.matches[m.index]
	m.index++
	return matched
}

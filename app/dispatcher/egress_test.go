package dispatcher

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/egresspolicy"
	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/session"
	"google.golang.org/protobuf/proto"
)

type testPacketReader struct{ packets buf.MultiBuffer }

func (r *testPacketReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	packets := r.packets
	r.packets = nil
	return packets, io.EOF
}

func testGuard(t *testing.T) *egressGuard {
	t.Helper()
	g := &egressGuard{}
	g.current.Store(&egressSnapshot{policy: testPolicy(t, nil)})
	return g
}

func testPolicy(t *testing.T, blocked []string) *egresspolicy.Policy {
	t.Helper()
	geoip, err := proto.Marshal(&geodata.GeoIPList{Entry: []*geodata.GeoIP{{Code: "WHITELIST", Cidr: []*geodata.CIDR{{Ip: []byte{203, 0, 113, 0}, Prefix: 24}}}}})
	if err != nil {
		t.Fatal(err)
	}
	sites := []*geodata.GeoSite{{Code: "DIRECT", Domain: []*geodata.Domain{{Type: geodata.Domain_Domain, Value: "example.ru"}}}}
	block := map[string]any{}
	if len(blocked) > 0 {
		entry := &geodata.GeoSite{Code: "BLOCK"}
		for _, host := range blocked {
			entry.Domain = append(entry.Domain, &geodata.Domain{Type: geodata.Domain_Full, Value: host})
		}
		sites = append(sites, entry)
		block["geosite"] = []string{"block"}
	}
	geosite, err := proto.Marshal(&geodata.GeoSiteList{Entry: sites})
	if err != nil {
		t.Fatal(err)
	}
	info := func(b []byte) map[string]any {
		hash := sha256.Sum256(b)
		return map[string]any{"sha256": hex.EncodeToString(hash[:]), "bytes": len(b)}
	}
	doc := map[string]any{"schema": "dropconnect.server-policy.v1", "default": "proxy", "order": []string{"block", "proxy", "direct"},
		"geodata": map[string]any{"geoip": info(geoip), "geosite": info(geosite)},
		"categories": map[string]any{
			"block": block, "proxy": map[string]any{},
			"direct": map[string]any{"geosite": []string{"direct"}, "geoip": []string{"whitelist"}},
		}}
	raw, _ := json.Marshal(doc)
	policy, err := egresspolicy.Load(raw, geoip, geosite)
	if err != nil {
		t.Fatal(err)
	}
	return policy
}

func testUDPPacket(host string) *buf.Buffer {
	b := buf.New()
	b.Write([]byte("test"))
	dest := net.UDPDestination(net.ParseAddress(host), 443)
	b.UDP = &dest
	return b
}

func TestGuardFiltersAndPinsEachUDPPacket(t *testing.T) {
	g := testGuard(t)
	r := &testPacketReader{packets: buf.MultiBuffer{testUDPPacket("203.0.113.42"), testUDPPacket("allowed.example"), testUDPPacket("example.ru")}}
	initial := net.UDPDestination(net.ParseAddress("allowed.example"), 443)
	lookup := func(string) ([]net.IP, error) { return []net.IP{net.ParseIP("8.8.8.8")}, nil }
	checked := net.UDPDestination(net.ParseAddress("8.8.8.8"), 443)
	got, err := g.wrapPackets(r, initial, checked, lookup, "", "", 0).ReadMultiBuffer()
	if err != io.EOF || len(got) != 1 || got[0].UDP.Address.String() != "8.8.8.8" || g.denied.Load() != 2 {
		t.Fatalf("unexpected packets, count or error: %d %d %v", len(got), g.denied.Load(), err)
	}
	buf.ReleaseMulti(got)
}

func TestGuardRechecksLiveUDPAfterPolicyReload(t *testing.T) {
	g := testGuard(t)
	const initialHost, sniffed, cached = "8.8.8.8", "sniffed.example", "cached.example"
	initial := net.UDPDestination(net.ParseAddress(initialHost), 443)
	r := &testPacketReader{}
	lookup := func(string) ([]net.IP, error) { return []net.IP{net.ParseIP("8.8.8.9")}, nil }
	reader := g.wrapPackets(r, initial, initial, lookup, "", sniffed, 0)
	expect := func(count int) {
		t.Helper()
		r.packets = buf.MultiBuffer{testUDPPacket(initialHost), testUDPPacket(cached)}
		got, err := reader.ReadMultiBuffer()
		defer buf.ReleaseMulti(got)
		if err != io.EOF || len(got) != count {
			t.Fatalf("received %d allowed packets, want %d: %v", len(got), count, err)
		}
	}
	original := g.current.Load().policy
	expect(2)
	g.current.Store(&egressSnapshot{policy: testPolicy(t, []string{sniffed, cached}), generation: 1})
	expect(0)
	g.current.Store(&egressSnapshot{policy: original, generation: 2})
	expect(2)
}

func TestGuardScopeAndFailClosedConfiguration(t *testing.T) {
	g := testGuard(t)
	ctx := session.ContextWithInbound(context.Background(), &session.Inbound{Name: "vless", User: &protocol.MemoryUser{}})
	unknown := func() *serial.TypedMessage { return nil }
	dns := func() *serial.TypedMessage { return &serial.TypedMessage{Type: "xray.proxy.dns.Config"} }
	if !g.applies(ctx, "DIRECT", unknown) || g.applies(ctx, "DNS_OUT", dns) || !g.applies(ctx, "DNS_OUT", unknown) || g.applies(context.Background(), "DIRECT", unknown) {
		t.Fatal("incorrect user or service traffic scope")
	}
	t.Setenv("XRAY_EGRESS_POLICY_DIR", t.TempDir())
	if _, err := loadEgressGuard(); err == nil {
		t.Fatal("missing policy bundle must fail startup")
	}
}

func TestGuardWritesOnlyAggregateStatus(t *testing.T) {
	g := testGuard(t)
	g.stop = make(chan struct{})
	g.statusFile = filepath.Join(t.TempDir(), "status.json")
	g.allowed.Add(3)
	g.denied.Add(2)
	if err := g.start(); err != nil {
		t.Fatal(err)
	}
	defer g.close()
	data, err := os.ReadFile(g.statusFile)
	if err != nil {
		t.Fatal(err)
	}
	var status map[string]any
	if err := json.Unmarshal(data, &status); err != nil {
		t.Fatal(err)
	}
	if status["allowed"] != float64(3) || status["denied"] != float64(2) || status["hotReload"] != true || len(status) != 9 {
		t.Fatalf("unexpected aggregate status: %v", status)
	}
}

func TestOnionEgressScope(t *testing.T) {
	const service = "kebydaexznrymbw6p3oewyykyakuitksbrdsvkyobf34q5ycvjsetqad.onion"
	snapshot := testGuard(t).current.Load()
	in := session.Inbound{Name: "vless", Tag: "ONION_VLESS_SECONDARY", VlessRoute: 60001, User: &protocol.MemoryUser{}}
	target := net.TCPDestination(net.DomainAddress(service), 443)
	noDNS := func(string) ([]net.IP, error) { t.Fatal("unexpected DNS lookup"); return nil, nil }
	for _, name := range []string{service, "www." + service} {
		dest := net.TCPDestination(net.DomainAddress(name), 443)
		got, action, err := snapshot.evaluate(&in, "TOR_ONION_EGRESS", name, dest, noDNS)
		if err != nil || action == egresspolicy.Block || got.Address.Domain() != name {
			t.Fatal(name, action, err)
		}
	}
	for _, bad := range []string{"example.org", "x" + service[1:], "." + service, "127.0.0.1"} {
		dest := net.TCPDestination(net.ParseAddress(bad), 443)
		if _, _, err := snapshot.evaluate(&in, "TOR_ONION_EGRESS", bad, dest, noDNS); err == nil {
			t.Fatal(bad)
		}
	}
	for _, change := range []func(*session.Inbound){func(i *session.Inbound) { i.VlessRoute++ }, func(i *session.Inbound) { i.Tag = "other" }, func(i *session.Inbound) { i.User = nil }, func(i *session.Inbound) { i.Name = "socks" }} {
		altered := in
		change(&altered)
		if _, _, err := snapshot.evaluate(&altered, "TOR_ONION_EGRESS", service, target, noDNS); err == nil {
			t.Fatal("unexpected route")
		}
	}
	if _, _, err := snapshot.evaluate(&in, "TOR_ONION_EGRESS", "example.org", target, noDNS); err == nil {
		t.Fatal("mismatched name")
	}
	if _, _, err := snapshot.evaluate(&in, "TOR_ONION_EGRESS", service, net.UDPDestination(target.Address, 443), noDNS); err == nil {
		t.Fatal("UDP accepted")
	}
	if _, _, err := snapshot.evaluate(&in, "ORDINARY_EGRESS", service, target, nil); err == nil {
		t.Fatal("ordinary outbound skipped DNS")
	}
}

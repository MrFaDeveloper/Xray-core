package egresspolicy

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	"google.golang.org/protobuf/proto"
)

func testData(t *testing.T) ([]byte, []byte, []byte) {
	t.Helper()
	geoip, err := proto.Marshal(&geodata.GeoIPList{Entry: []*geodata.GeoIP{{Code: "WHITELIST", Cidr: []*geodata.CIDR{
		{Ip: []byte{203, 0, 113, 0}, Prefix: 24},
		{Ip: net.ParseIP("2001:db8::").To16(), Prefix: 32},
	}}}})
	if err != nil {
		t.Fatal(err)
	}
	geosite, err := proto.Marshal(&geodata.GeoSiteList{Entry: []*geodata.GeoSite{
		{Code: "BLOCK", Domain: []*geodata.Domain{{Type: geodata.Domain_Domain, Value: "ads.example.ru"}}},
		{Code: "PROXY", Domain: []*geodata.Domain{{Type: geodata.Domain_Domain, Value: "blocked.example.ru"}}},
		{Code: "DIRECT", Domain: []*geodata.Domain{{Type: geodata.Domain_Domain, Value: "example.ru"}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	info := func(b []byte) fileInfo {
		hash := sha256.Sum256(b)
		return fileInfo{SHA256: hex.EncodeToString(hash[:]), Bytes: len(b)}
	}
	doc := document{Schema: "dropconnect.server-policy.v1", SourceSHA: "test", Default: "proxy",
		Order:   []string{"block", "proxy", "direct"},
		GeoData: map[string]fileInfo{"geoip": info(geoip), "geosite": info(geosite)},
		Categories: map[string]category{
			"block": {GeoSite: []string{"block"}}, "proxy": {GeoSite: []string{"proxy"}},
			"direct": {GeoSite: []string{"direct"}, GeoIP: []string{"whitelist"}},
		}}
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	return raw, geoip, geosite
}

func TestEvaluatePinsOnlyCheckedAddresses(t *testing.T) {
	raw, geoip, geosite := testData(t)
	p, err := Load(raw, geoip, geosite)
	if err != nil {
		t.Fatal(err)
	}
	target := net.TCPDestination(net.DomainAddress("example.com"), 443)
	lookup := func(ips ...string) Lookup {
		return func(string) ([]net.IP, error) {
			var result []net.IP
			for _, ip := range ips {
				result = append(result, net.ParseIP(ip))
			}
			return result, nil
		}
	}
	checked, decision, err := p.Evaluate("example.com", target, lookup("8.8.8.8", "1.1.1.1"))
	if err != nil || decision != Unmatched || !checked.Address.Family().IsIP() || checked.Address.String() != "8.8.8.8" {
		t.Fatalf("allowed destination not pinned: %v %v %v", checked, decision, err)
	}
	_, decision, err = p.Evaluate("example.com", target, lookup("8.8.8.8", "203.0.113.1"))
	if err != nil || decision != Direct {
		t.Fatalf("mixed DNS answer was not blocked: %v %v", decision, err)
	}
	checked, decision, err = p.Evaluate("blocked.example.ru", target, lookup("203.0.113.1"))
	if err != nil || decision != Proxy || checked.Address.String() != "203.0.113.1" {
		t.Fatalf("proxy domain exception lost: %v %v %v", checked, decision, err)
	}
	_, _, err = p.Evaluate("example.com", target, func(string) ([]net.IP, error) { return nil, errors.New("DNS failure") })
	if err == nil {
		t.Fatal("DNS failure must fail closed")
	}
	_, decision, err = p.Evaluate("ads.example.ru", target, nil)
	if err != nil || decision != Block {
		t.Fatal("known blocked domain should not require DNS")
	}
}

func TestBuiltPolicy(t *testing.T) {
	dir := os.Getenv("DROPCONNECT_POLICY_TEST_DIR")
	if dir == "" {
		t.Skip("built policy not supplied")
	}
	read := func(name string) []byte {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	_, err := Load(read("server-policy.json"), read("geoip.dat"), read("geosite.dat"))
	if err != nil {
		t.Fatal(err)
	}
}

func TestPolicyPrecedenceAndIP(t *testing.T) {
	raw, geoip, geosite := testData(t)
	p, err := Load(raw, geoip, geosite)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		domain string
		ip     net.IP
		want   Decision
	}{
		{"ads.example.ru", nil, Block},
		{"blocked.example.ru", net.ParseIP("203.0.113.1"), Proxy},
		{"www.example.ru", nil, Direct},
		{"", net.ParseIP("203.0.113.1"), Direct},
		{"", net.ParseIP("2001:db8::42"), Direct},
		{"example.com", net.ParseIP("8.8.8.8"), Unmatched},
	} {
		if got := p.Match(tc.domain, tc.ip); got != tc.want {
			t.Errorf("Match(%s, %s) = %v, want %v", tc.domain, tc.ip, got, tc.want)
		}
	}
}

func TestRejectsCorruptDataAndWrongOrder(t *testing.T) {
	raw, geoip, geosite := testData(t)
	if _, err := Load(raw, append(append([]byte{}, geoip...), 0), geosite); err == nil {
		t.Fatal("corrupt geoip accepted")
	}
	var doc document
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	doc.Order = []string{"direct", "proxy", "block"}
	raw, _ = json.Marshal(doc)
	if _, err := Load(raw, geoip, geosite); err == nil {
		t.Fatal("wrong precedence accepted")
	}
}

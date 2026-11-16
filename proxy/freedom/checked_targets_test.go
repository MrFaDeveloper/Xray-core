package freedom

import (
	stderrors "errors"
	"testing"

	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
)

func TestCheckedTargets(t *testing.T) {
	denyPrivate := &FinalRule{action: RuleAction_Block, network: allNetworks, ip: geodata.GetPrivateIPMatcher()}
	h := &Handler{finalRules: []*FinalRule{denyPrivate}}
	dest := net.TCPDestination(net.DomainAddress("example.test"), 443)
	for _, tc := range []struct {
		name        string
		ips         []net.IP
		lookupErr   error
		wantTargets int
		wantBlocked bool
		wantErr     bool
	}{
		{name: "public ipv4 and ipv6", ips: []net.IP{net.ParseIP("8.8.8.8"), net.ParseIP("2606:4700:4700::1111")}, wantTargets: 2},
		{name: "one private answer blocks all", ips: []net.IP{net.ParseIP("8.8.8.8"), net.ParseIP("10.0.0.1")}, wantBlocked: true},
		{name: "private ipv6", ips: []net.IP{net.ParseIP("fd00::1")}, wantBlocked: true},
		{name: "empty answer fails closed", wantErr: true},
		{name: "lookup failure fails closed", lookupErr: stderrors.New("dns unavailable"), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			targets, blocked, rule, err := h.checkedTargets(dest, nil, func(domain string) ([]net.IP, error) {
				calls++
				if domain != "example.test" {
					t.Fatalf("unexpected lookup: %s", domain)
				}
				return tc.ips, tc.lookupErr
			})
			if calls != 1 || (err != nil) != tc.wantErr || (blocked != nil) != tc.wantBlocked || len(targets) != tc.wantTargets {
				t.Fatalf("calls=%d targets=%v blocked=%v error=%v", calls, targets, blocked, err)
			}
			if tc.wantBlocked && rule != denyPrivate {
				t.Fatal("wrong blocking rule")
			}
			for _, target := range targets {
				if !target.Address.Family().IsIP() || target.Network != dest.Network || target.Port != dest.Port {
					t.Fatalf("not a pinned IP destination: %v", target)
				}
			}
		})
	}
}

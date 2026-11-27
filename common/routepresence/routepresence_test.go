package routepresence

import (
	"net"
	"testing"
)

func TestProxyRouteRequiresLocalPeerAndOneRecognisedHeader(t *testing.T) {
	local := &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 123}
	remote := &net.TCPAddr{IP: net.ParseIP("1.1.1.1"), Port: 123}
	if ProxyRoute(local, []string{"bridge"}, []string{"auth"}, "auth") != "bridge" {
		t.Fatal("trusted bridge route lost")
	}
	if ProxyRoute(local, []string{"direct"}, []string{"auth"}, "auth") != "direct" {
		t.Fatal("trusted direct route lost")
	}
	for _, got := range []string{ProxyRoute(remote, []string{"bridge"}, []string{"auth"}, "auth"), ProxyRoute(local, []string{"bridge"}, []string{"wrong"}, "auth"),
		ProxyRoute(local, []string{"bridge", "direct"}, []string{"auth"}, "auth"), ProxyRoute(local, nil, []string{"auth"}, "auth")} {
		if got != "unknown" {
			t.Fatalf("untrusted route accepted: %s", got)
		}
	}
}

func TestPeerRoute(t *testing.T) {
	bridge := net.ParseIP("203.0.113.107")
	cases := []struct{ ip, want string }{{"203.0.113.107", "bridge"}, {"1.1.1.1", "direct"}, {"127.0.0.1", "unknown"}, {"10.0.0.2", "unknown"}}
	for _, tc := range cases {
		got := PeerRoute(&net.UDPAddr{IP: net.ParseIP(tc.ip)}, bridge)
		if got != tc.want {
			t.Fatalf("%s: %s", tc.ip, got)
		}
	}
}

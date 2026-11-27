// Package routepresence validates the local route classification configuration.
package routepresence

import (
	"crypto/subtle"
	"encoding/json"
	"net"
	"os"
	"sync"
	"time"
)

const ConfigPath = "/etc/xray/route-presence.json"

type config struct {
	BridgeIP    string `json:"bridgeIp"`
	Enabled     bool   `json:"enabled"`
	ProxySecret string `json:"proxySecret"`
}

var cached struct {
	sync.Mutex
	until   time.Time
	address net.IP
	secret  string
}

// BridgeIP returns nil when the node is not explicitly configured for route accounting.
func credentials() (net.IP, string) {
	cached.Lock()
	defer cached.Unlock()
	if time.Now().Before(cached.until) {
		return cached.address, cached.secret
	}
	cached.until = time.Now().Add(5 * time.Second)
	cached.address = nil
	cached.secret = ""
	raw, err := os.ReadFile(ConfigPath)
	if err != nil || len(raw) > 4096 {
		return nil, ""
	}
	var c config
	if json.Unmarshal(raw, &c) != nil || !c.Enabled {
		return nil, ""
	}
	ip := net.ParseIP(c.BridgeIP)
	if ip == nil || !ip.IsGlobalUnicast() || ip.IsPrivate() {
		return nil, ""
	}
	if len(c.ProxySecret) != 43 {
		return nil, ""
	}
	for _, ch := range c.ProxySecret {
		if !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '-' || ch == '_') {
			return nil, ""
		}
	}
	cached.address = ip
	cached.secret = c.ProxySecret
	return cached.address, cached.secret
}

func BridgeIP() net.IP { ip, _ := credentials(); return ip }
func Ready() bool      { return BridgeIP() != nil }

// PeerRoute is for transports such as Hysteria where peer is the actual socket peer.
func PeerRoute(peer net.Addr, bridge net.IP) string {
	if bridge == nil || peer == nil {
		return "unknown"
	}
	var ip net.IP
	switch a := peer.(type) {
	case *net.TCPAddr:
		ip = a.IP
	case *net.UDPAddr:
		ip = a.IP
	default:
		return "unknown"
	}
	if ip == nil || !ip.IsGlobalUnicast() || ip.IsPrivate() {
		return "unknown"
	}
	if ip.Equal(bridge) {
		return "bridge"
	}
	return "direct"
}

// ProxyRoute accepts only the header overwritten by our local nginx proxy.
// Missing or ambiguous headers, unconfigured nodes, and non-loopback peers are unknown.
func ProxyRoute(peer net.Addr, values, auth []string, secret string) string {
	if secret == "" || len(values) != 1 || len(auth) != 1 || peer == nil || subtle.ConstantTimeCompare([]byte(auth[0]), []byte(secret)) != 1 {
		return "unknown"
	}
	var ip net.IP
	switch a := peer.(type) {
	case *net.TCPAddr:
		ip = a.IP
	default:
		return "unknown"
	}
	if ip == nil || !ip.IsLoopback() {
		return "unknown"
	}
	if values[0] == "direct" || values[0] == "bridge" {
		return values[0]
	}
	return "unknown"
}

func TrustedProxyRoute(peer net.Addr, values, auth []string) string {
	_, secret := credentials()
	return ProxyRoute(peer, values, auth, secret)
}

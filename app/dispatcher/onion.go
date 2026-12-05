package dispatcher

import (
	"bytes"
	"crypto/sha3"
	"encoding/base32"
	"fmt"
	"strings"

	"github.com/xtls/xray-core/common/egresspolicy"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
)

// Tor resolves v3 service identifiers itself. Only the dedicated onion-only
// SOCKS listener is allowed to receive a name instead of a checked public IP.
func (s *egressSnapshot) evaluate(in *session.Inbound, out, name string, dest net.Destination, lookup egresspolicy.Lookup) (net.Destination, egresspolicy.Decision, error) {
	if out != "TOR_ONION_EGRESS" {
		return s.policy.Evaluate(name, dest, lookup)
	}
	if in == nil || in.User == nil || in.Name != "vless" || in.VlessRoute != 60001 ||
		(in.Tag != "ONION_VLESS_PRIMARY" && in.Tag != "ONION_VLESS_SECONDARY") ||
		dest.Address == nil || dest.Network != net.Network_TCP || !dest.Address.Family().IsDomain() {
		return net.Destination{}, egresspolicy.Block, fmt.Errorf("invalid onion egress route")
	}
	host := strings.ToLower(strings.TrimSuffix(dest.Address.Domain(), "."))
	if !strings.EqualFold(host, strings.TrimSuffix(name, ".")) || !validOnionService(host) {
		return net.Destination{}, egresspolicy.Block, fmt.Errorf("invalid onion service destination")
	}
	dest.Address = net.DomainAddress(host)
	return dest, s.policy.Match(host, nil), nil
}

func validOnionService(host string) bool {
	if len(host) > 253 || !strings.HasSuffix(host, ".onion") {
		return false
	}
	labels := strings.Split(strings.TrimSuffix(host, ".onion"), ".")
	for _, label := range labels[:len(labels)-1] {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, c := range label {
			if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
				return false
			}
		}
	}
	id := labels[len(labels)-1]
	if len(id) != 56 {
		return false
	}
	var raw [35]byte
	n, err := base32.StdEncoding.Decode(raw[:], []byte(strings.ToUpper(id)))
	if err != nil || n != len(raw) || raw[34] != 3 {
		return false
	}
	var input [15 + 32 + 1]byte
	copy(input[:15], ".onion checksum")
	copy(input[15:47], raw[:32])
	input[47] = raw[34]
	sum := sha3.Sum256(input[:])
	return bytes.Equal(sum[:2], raw[32:34])
}

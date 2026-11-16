package egresspolicy

import (
	"fmt"

	"github.com/xtls/xray-core/common/net"
)

type Lookup func(domain string) ([]net.IP, error)

// Evaluate checks the routing name and the actual IP to be dialled. For a
// domain target, it returns a literal checked address, not the original name.
// The caller must apply the returned destination and separately police any
// additional per-packet UDP destinations.
func (p *Policy) Evaluate(domain string, target net.Destination, lookup Lookup) (net.Destination, Decision, error) {
	if !target.IsValid() {
		return net.Destination{}, Unmatched, fmt.Errorf("invalid destination")
	}
	if target.Address.Family().IsIP() {
		return target, p.Match(domain, target.Address.IP()), nil
	}
	if !target.Address.Family().IsDomain() {
		return net.Destination{}, Unmatched, fmt.Errorf("destination cannot be resolved")
	}
	if domain == "" {
		domain = target.Address.Domain()
	}
	// A block cannot be overridden by any later IP rule. This avoids a DNS
	// query for domains already denied by the highest-priority category.
	nameDecision := p.Match(domain, nil)
	if nameDecision == Block {
		return target, Block, nil
	}
	if nameDecision == Direct && p.groups[1].ip == nil {
		return target, Direct, nil
	}
	if lookup == nil {
		return net.Destination{}, Unmatched, fmt.Errorf("destination cannot be resolved")
	}
	ips, err := lookup(target.Address.Domain())
	if err != nil {
		return net.Destination{}, Unmatched, err
	}
	if len(ips) == 0 {
		return net.Destination{}, Unmatched, fmt.Errorf("DNS returned no addresses")
	}
	decision := Unmatched
	var selected net.Address
	for _, ip := range ips {
		address := net.IPAddress(ip)
		if address == nil {
			return net.Destination{}, Unmatched, fmt.Errorf("DNS returned an invalid IP")
		}
		current := p.Match(domain, ip)
		if current == Block || current == Direct {
			return target, current, nil
		}
		if selected == nil {
			selected = address
			decision = current
		}
	}
	target.Address = selected
	return target, decision, nil
}

// Package egresspolicy compiles DropConnect's routing categories for server use.
// It does not install or enforce the policy by itself.
package egresspolicy

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	"google.golang.org/protobuf/proto"
)

type fileInfo struct {
	SHA256 string `json:"sha256"`
	Bytes  int    `json:"bytes"`
}

type category struct {
	GeoSite []string `json:"geosite"`
	GeoIP   []string `json:"geoip"`
}

type document struct {
	Schema     string              `json:"schema"`
	SourceSHA  string              `json:"sourcePolicySha256"`
	GeoData    map[string]fileInfo `json:"geodata"`
	Order      []string            `json:"order"`
	Default    string              `json:"default"`
	Categories map[string]category `json:"categories"`
}

type Decision uint8

const (
	Unmatched Decision = iota
	Block
	Proxy
	Direct
)

type matcher struct {
	domain geodata.DomainMatcher
	ip     geodata.IPMatcher
}

type Policy struct {
	groups [3]matcher
	SHA256 string
}

// Load verifies the supplied data against its policy document before compiling
// matchers. The caller is responsible for authenticating the document itself.
func Load(raw, geoip, geosite []byte) (*Policy, error) {
	var doc document
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("invalid policy: %w", err)
	}
	if doc.Schema != "dropconnect.server-policy.v1" || doc.Default != "proxy" || len(doc.Order) != 3 || doc.Order[0] != "block" || doc.Order[1] != "proxy" || doc.Order[2] != "direct" {
		return nil, fmt.Errorf("unsupported policy schema or precedence")
	}
	for _, item := range []struct {
		name string
		data []byte
	}{{"geoip", geoip}, {"geosite", geosite}} {
		info, ok := doc.GeoData[item.name]
		sum := sha256.Sum256(item.data)
		if !ok || info.Bytes == 0 || len(item.data) != info.Bytes || hex.EncodeToString(sum[:]) != info.SHA256 {
			return nil, fmt.Errorf("%s does not match policy", item.name)
		}
	}
	var ips geodata.GeoIPList
	var sites geodata.GeoSiteList
	if err := proto.Unmarshal(geoip, &ips); err != nil {
		return nil, fmt.Errorf("invalid geoip: %w", err)
	}
	if err := proto.Unmarshal(geosite, &sites); err != nil {
		return nil, fmt.Errorf("invalid geosite: %w", err)
	}
	ipTags := make(map[string]*geodata.GeoIP, len(ips.Entry))
	for _, entry := range ips.Entry {
		key := strings.ToLower(entry.Code)
		if _, exists := ipTags[key]; exists || key == "" || entry.ReverseMatch {
			return nil, fmt.Errorf("invalid or duplicate geoip tag %q", key)
		}
		ipTags[key] = entry
	}
	siteTags := make(map[string]*geodata.GeoSite, len(sites.Entry))
	for _, entry := range sites.Entry {
		key := strings.ToLower(entry.Code)
		if _, exists := siteTags[key]; exists || key == "" {
			return nil, fmt.Errorf("invalid or duplicate geosite tag %q", key)
		}
		siteTags[key] = entry
	}
	p := &Policy{SHA256: doc.SourceSHA}
	for i, action := range doc.Order {
		cat, ok := doc.Categories[action]
		if !ok {
			return nil, fmt.Errorf("missing category %s", action)
		}
		var domainRules []*geodata.DomainRule
		for _, name := range cat.GeoSite {
			entry, found := siteTags[strings.ToLower(name)]
			if !found {
				return nil, fmt.Errorf("missing geosite tag %s", name)
			}
			for _, domain := range entry.Domain {
				domainRules = append(domainRules, &geodata.DomainRule{Value: &geodata.DomainRule_Custom{Custom: domain}})
			}
		}
		if len(domainRules) != 0 {
			m, err := geodata.DomainReg.BuildDomainMatcher(domainRules)
			if err != nil {
				return nil, fmt.Errorf("compile %s domains: %w", action, err)
			}
			p.groups[i].domain = m
		}
		var ipRules []*geodata.IPRule
		for _, name := range cat.GeoIP {
			entry, found := ipTags[strings.ToLower(name)]
			if !found {
				return nil, fmt.Errorf("missing geoip tag %s", name)
			}
			for _, cidr := range entry.Cidr {
				ipRules = append(ipRules, &geodata.IPRule{Value: &geodata.IPRule_Custom{Custom: &geodata.CIDRRule{Cidr: cidr}}})
			}
		}
		if len(ipRules) != 0 {
			m, err := geodata.IPReg.BuildIPMatcher(ipRules)
			if err != nil {
				return nil, fmt.Errorf("compile %s IPs: %w", action, err)
			}
			p.groups[i].ip = m
		}
	}
	return p, nil
}

// Match preserves block > proxy > direct. Unmatched is distinct from the
// default proxy route so an IP can still be checked after DNS resolution.
func (p *Policy) Match(domain string, ip net.IP) Decision {
	domain = strings.ToLower(domain)
	for i, group := range p.groups {
		if (domain != "" && group.domain != nil && group.domain.MatchAny(domain)) || (ip != nil && group.ip != nil && group.ip.Match(ip)) {
			return Decision(i + 1)
		}
	}
	return Unmatched
}

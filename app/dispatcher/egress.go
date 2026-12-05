package dispatcher

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/egresspolicy"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/dns"
)

type egressSnapshot struct {
	policy     *egresspolicy.Policy
	bundle     string
	generation uint64
}

type egressGuard struct {
	current      atomic.Pointer[egressSnapshot]
	policyDir    string
	denied       atomic.Uint64
	allowed      atomic.Uint64
	lookupErrors atomic.Uint64
	statusFile   string
	startedAt    string
	stop         chan struct{}
	once         sync.Once
}

// An unset variable keeps the existing server behaviour. When enabled, a
// missing or inconsistent bundle fails startup rather than disabling checks.
func loadEgressGuard() (*egressGuard, error) {
	dir := os.Getenv("XRAY_EGRESS_POLICY_DIR")
	if dir == "" {
		return nil, nil
	}
	bundle, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return nil, fmt.Errorf("resolve egress policy bundle: %w", err)
	}
	policy, err := loadEgressBundle(bundle)
	if err != nil {
		return nil, err
	}
	guard := &egressGuard{
		policyDir:  dir,
		stop:       make(chan struct{}),
		statusFile: os.Getenv("XRAY_EGRESS_STATUS_FILE"),
		startedAt:  time.Now().UTC().Format(time.RFC3339Nano),
	}
	guard.current.Store(&egressSnapshot{policy: policy, bundle: bundle})
	return guard, nil
}

func loadEgressBundle(dir string) (*egresspolicy.Policy, error) {
	read := func(name string) ([]byte, error) { return os.ReadFile(filepath.Join(dir, name)) }
	raw, err := read("server-policy.json")
	if err != nil {
		return nil, fmt.Errorf("read egress policy: %w", err)
	}
	geoip, err := read("geoip.dat")
	if err != nil {
		return nil, fmt.Errorf("read egress geoip: %w", err)
	}
	geosite, err := read("geosite.dat")
	if err != nil {
		return nil, fmt.Errorf("read egress geosite: %w", err)
	}
	p, err := egresspolicy.Load(raw, geoip, geosite)
	if err != nil {
		return nil, fmt.Errorf("load egress policy: %w", err)
	}
	return p, nil
}

func (g *egressGuard) reload() (bool, error) {
	current := g.current.Load()
	bundle, err := filepath.EvalSymlinks(g.policyDir)
	if err != nil {
		return false, err
	}
	if bundle == current.bundle {
		return false, nil
	}
	policy, err := loadEgressBundle(bundle)
	if err != nil {
		return false, err
	}
	// The updater can roll back the link while a larger bundle is being parsed.
	selected, err := filepath.EvalSymlinks(g.policyDir)
	if err != nil || selected != bundle {
		return false, err
	}
	g.current.Store(&egressSnapshot{policy: policy, bundle: bundle, generation: current.generation + 1})
	return true, nil
}

func (g *egressGuard) writeStatus() error {
	if g.statusFile == "" {
		return nil
	}
	snapshot := g.current.Load()
	data, err := json.Marshal(map[string]any{"policySha256": snapshot.policy.SHA256, "pid": os.Getpid(),
		"policyBundle": filepath.Base(snapshot.bundle), "hotReload": true, "instanceStartedAt": g.startedAt,
		"updatedAt": time.Now().UTC().Format(time.RFC3339), "allowed": g.allowed.Load(),
		"denied": g.denied.Load(), "lookupErrors": g.lookupErrors.Load()})
	if err != nil {
		return err
	}
	dir := filepath.Dir(g.statusFile)
	f, err := os.CreateTemp(dir, ".egress-status-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if _, err = f.Write(append(data, '\n')); err == nil {
		err = f.Chmod(0644)
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(name, g.statusFile)
}

func (g *egressGuard) start() error {
	if err := g.writeStatus(); err != nil {
		return fmt.Errorf("cannot write egress status: %w", err)
	}
	errors.LogInfo(context.Background(), "egress policy loaded: ", g.current.Load().policy.SHA256)
	go func() {
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		reloader := time.NewTicker(10 * time.Second)
		defer reloader.Stop()
		var previous uint64
		for {
			select {
			case <-g.stop:
				return
			case <-reloader.C:
				changed, err := g.reload()
				if err != nil {
					errors.LogWarningInner(context.Background(), err, "cannot reload egress policy")
				}
				if changed {
					if err := g.writeStatus(); err != nil {
						errors.LogWarningInner(context.Background(), err, "cannot write egress status")
					}
				}
			case <-ticker.C:
				if err := g.writeStatus(); err != nil {
					errors.LogWarningInner(context.Background(), err, "cannot write egress status")
				}
				if count := g.denied.Load(); count != previous {
					errors.LogInfo(context.Background(), "egress policy denied total: ", count)
					previous = count
				}
			}
		}
	}()
	return nil
}

func (g *egressGuard) close() {
	if g.stop != nil {
		g.once.Do(func() { close(g.stop) })
	}
}

func (*egressGuard) applies(ctx context.Context, outbound string, settings func() *serial.TypedMessage) bool {
	// These handlers terminate traffic locally and do not connect to the
	// requested destination. In particular DNS_OUT is the panel's DNS hijack.
	switch outbound {
	case "DNS_OUT", "BLOCK", "TORRENT":
		if message := settings(); message != nil && (message.Type == "xray.proxy.dns.Config" || message.Type == "xray.proxy.blackhole.Config") {
			return false
		}
	}
	inbound := session.InboundFromContext(ctx)
	if inbound == nil || inbound.User == nil {
		return false
	}
	switch {
	case inbound.Name == "vless", inbound.Name == "vmess", inbound.Name == "trojan", inbound.Name == "hysteria", inbound.Name == "wireguard", inbound.Name == "masque", strings.HasPrefix(inbound.Name, "shadowsocks"):
		return true
	default:
		return false
	}
}

func (d *DefaultDispatcher) egressLookup(domain string) ([]net.IP, error) {
	if d.dns == nil {
		return nil, fmt.Errorf("DNS is unavailable")
	}
	ips, _, err := d.dns.LookupIP(domain, dns.IPOption{IPv4Enable: true, IPv6Enable: true})
	return ips, err
}

// The node agent uses this access event to notify the owner. Do not include a
// source address, destination or free-form data from the rejected connection.
func recordEgressDirectRejection(email string, decision egresspolicy.Decision, err error) {
	if err != nil || decision != egresspolicy.Direct || email == "" {
		return
	}
	for _, digit := range email {
		if digit < '0' || digit > '9' {
			return
		}
	}
	log.Record(&log.AccessMessage{
		From: "-", To: "-", Status: log.AccessRejected,
		Reason: "dropconnect-egress-direct", Email: email,
	})
}

type packetDecision struct {
	target  net.Destination
	allowed bool
	until   time.Time
}

type guardedPacketReader struct {
	reader            buf.Reader
	guard             *egressGuard
	initial           net.Destination
	checked           net.Destination
	lookup            egresspolicy.Lookup
	email             string
	sniffed           string
	initialGeneration uint64
	cacheGeneration   uint64
	cache             map[string]packetDecision
}

func (r *guardedPacketReader) Interrupt() { _ = common.Interrupt(r.reader) }

func (r *guardedPacketReader) Close() error { return common.Close(r.reader) }

func (g *egressGuard) wrapPackets(reader buf.Reader, initial, checked net.Destination, lookup egresspolicy.Lookup, email, sniffed string, generation uint64) buf.Reader {
	return &guardedPacketReader{reader: reader, guard: g, initial: initial, checked: checked, lookup: lookup,
		email: email, sniffed: sniffed, initialGeneration: generation, cacheGeneration: generation, cache: make(map[string]packetDecision)}
}

func (r *guardedPacketReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	for {
		buffers, readErr := r.reader.ReadMultiBuffer()
		snapshot := r.guard.current.Load()
		if r.cacheGeneration != snapshot.generation {
			clear(r.cache)
			r.cacheGeneration = snapshot.generation
		}
		kept := buffers[:0]
		for _, b := range buffers {
			if b.UDP == nil {
				kept = append(kept, b)
				continue
			}
			dest := *b.UDP
			if !dest.IsValid() {
				r.guard.denied.Add(1)
				b.Release()
				continue
			}
			if dest == r.initial && r.initialGeneration == snapshot.generation {
				checked := r.checked
				b.UDP = &checked
				r.guard.allowed.Add(1)
				kept = append(kept, b)
				continue
			}
			key := dest.String()
			result, hit := r.cache[key]
			if !hit || time.Now().After(result.until) {
				name := ""
				if dest == r.initial {
					name = r.sniffed
				}
				checked, action, err := snapshot.policy.Evaluate(name, dest, r.lookup)
				if err != nil {
					r.guard.lookupErrors.Add(1)
				}
				recordEgressDirectRejection(r.email, action, err)
				result = packetDecision{target: checked, allowed: err == nil && action != egresspolicy.Block && action != egresspolicy.Direct, until: time.Now().Add(30 * time.Second)}
				if len(r.cache) >= 256 {
					clear(r.cache)
				}
				r.cache[key] = result
			}
			if !result.allowed {
				r.guard.denied.Add(1)
				b.Release()
				continue
			}
			checked := result.target
			r.guard.allowed.Add(1)
			b.UDP = &checked
			kept = append(kept, b)
		}
		if len(kept) > 0 || readErr != nil {
			return kept, readErr
		}
	}
}

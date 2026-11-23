// Package wlquota counts per-user traffic on "whitelist" (WL) inbounds and
// slows a user down on those inbounds once their WL allowance is spent.
//
// It is a DropConnect addition that is switched on only by environment
// variables, so a node without them behaves exactly like stock Xray:
//
//	XRAY_WL_STATE_DIR   directory for the journal and the policy (enables the feature)
//	XRAY_WL_INBOUND_RE  inbound tags that are WL (default `_CDN_XHTTP$`)
//	XRAY_WL_FREE_RULES  routing rule tags whose traffic is not charged
//	                    (default `wl-ping,wl-monitor,wl-wifi-block`: reachability
//	                    checks, monitor probes and blocked Wi-Fi traffic)
//
// The rule is known only after routing, while bytes are counted from the first
// read, so a link's WL bytes are held by its Gate until routing decides: a free
// rule drops them, any other outcome (including a failed or missing route)
// charges them.
//
// Counting piggybacks on the very same Add() calls that feed the stock
// `user>>>EMAIL>>>traffic>>>uplink|downlink` counters (see app/dispatcher), so
// the WL bytes of a user are, by construction, exactly the bytes the stock
// per-user counter sees on WL inbounds — no byte is added twice or skipped.
//
// The bytes leave the process through an append-only journal
// (`usage.jsonl`): every flush atomically swaps the per-user pending sums to
// zero and appends one JSON line with a (boot, seq) id. A failed write puts the
// bytes back, so nothing is lost; the collector deduplicates on (boot, seq), so
// nothing is counted twice. The journal is flushed every FlushInterval and on
// shutdown.
//
// The policy (`policy.json`, written by the node agent) carries the remaining
// allowance per user and the throttle rate. A user whose local remaining
// allowance drops to zero is throttled on WL inbounds only, with a per-user
// rate shared fairly between that user's live WL connections.
//
// A second class is switched on by `XRAY_WL_TF_INBOUND_RE`: matching inbounds
// are "free but capped". Their bytes are never charged to the journal, so they
// do not spend the whitelist allowance, and every link is always paced at the
// fixed per-user rate `XRAY_WL_TF_RATE_BPS` (10 Mbit/s by default), split
// fairly between that user's live free-class connections. This lets a CDN line
// sold as "does not spend gigabytes" be metered by bandwidth, not volume.
package wlquota

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/features/stats"
)

const (
	envStateDir  = "XRAY_WL_STATE_DIR"
	envInboundRE = "XRAY_WL_INBOUND_RE"
	envFreeRules = "XRAY_WL_FREE_RULES"
	// Inbounds that are free of charge but paced at a fixed rate.
	envTFInboundRE = "XRAY_WL_TF_INBOUND_RE"
	envTFRateBPS   = "XRAY_WL_TF_RATE_BPS"

	defaultInboundRE = `_CDN_XHTTP$`
	defaultFreeRules = "wl-ping,wl-monitor,wl-wifi-block"
	// 10 Mbit/s expressed in bytes per second.
	defaultTFRateBytesPerSec int64 = 10_000_000 / 8

	JournalName = "usage.jsonl"
	LockName    = "usage.lock"
	PolicyName  = "policy.json"

	// Directions in a journal entry: [uplink, downlink].
	DirUp   = 0
	DirDown = 1
)

var (
	// FlushInterval is how often pending bytes are written to the journal.
	FlushInterval = 5 * time.Second
	// PolicyInterval is how often policy.json is checked for changes.
	PolicyInterval = 2 * time.Second
	// PolicyMaxAge: an older policy is ignored (fail-open) — a dead agent must
	// never keep paying users throttled.
	PolicyMaxAge = 15 * time.Minute
	// ActiveWindow: a connection that moved bytes this recently shares the rate.
	ActiveWindow = 2 * time.Second
	// BurstBytes each throttled connection may send without waiting.
	BurstBytes int64 = 16 << 10
	// maxRing bounds the journal entries kept for unacknowledged accounting.
	maxRing = 4096
)

// Entry is one journal line.
type Entry struct {
	Boot  string              `json:"boot"`
	Seq   uint64              `json:"seq"`
	TS    int64               `json:"ts"`
	Users map[string][2]int64 `json:"u"`
}

// Policy is written by the node agent from the collector's answer.
type Policy struct {
	Version int `json:"v"`
	// ThrottleBytesPerSec is the per-user rate on WL inbounds once the
	// allowance is spent. 0 = shadow mode (count only, never throttle).
	ThrottleBytesPerSec int64 `json:"throttle_bytes_per_sec"`
	// Boot/AckedSeq: the newest journal entry of this node the collector has
	// already folded into Users. Entries after it are subtracted locally.
	Boot     string `json:"boot"`
	AckedSeq uint64 `json:"acked_seq"`
	// Users maps Xray email → remaining WL bytes for this node. Users not
	// listed are never throttled.
	Users map[string]int64 `json:"users"`
}

type user struct {
	email   string
	pending [2]atomic.Int64 // bytes not yet journaled

	hasLease atomic.Bool
	lease    atomic.Int64 // remaining from the policy
	unacked  atomic.Int64 // journaled after the policy's acked seq

	mu     sync.Mutex
	active [2]map[*link]time.Time // per direction

	// activeTF tracks the live free-class connections per direction, kept
	// apart from `active` so their fixed rate is not diluted by WL links and
	// vice versa.
	activeTF [2]map[*link]time.Time
}

func (u *user) remaining() int64 {
	return u.lease.Load() - u.unacked.Load() - u.pending[DirUp].Load() - u.pending[DirDown].Load()
}

type link struct {
	mu   sync.Mutex
	next time.Time
}

// Manager is the process-wide WL accountant.
type Manager struct {
	dir  string
	re   *regexp.Regexp
	tfRe *regexp.Regexp
	free map[string]bool
	boot string
	users sync.Map // email → *user

	flushMu sync.Mutex
	seq     uint64
	ring    []Entry // journaled entries not yet acknowledged by the policy

	rate       atomic.Int64 // bytes/sec, 0 = no throttling
	tfRate     atomic.Int64 // bytes/sec for free-class inbounds, 0 = off
	policyMod  time.Time
	policyLive atomic.Bool

	stop     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
	now      func() time.Time
	sleep    func(time.Duration)
}

var (
	globalOnce sync.Once
	global     *Manager
)

// Global returns the process manager, or nil when the feature is off.
func Global() *Manager {
	globalOnce.Do(func() {
		dir := os.Getenv(envStateDir)
		if dir == "" {
			return
		}
		expr := os.Getenv(envInboundRE)
		if expr == "" {
			expr = defaultInboundRE
		}
		m, err := New(dir, expr)
		if err != nil {
			os.Stderr.WriteString("wlquota: disabled: " + err.Error() + "\n")
			return
		}
		rules, ok := os.LookupEnv(envFreeRules)
		if !ok {
			rules = defaultFreeRules
		}
		m.SetFreeRules(rules)
		if expr := os.Getenv(envTFInboundRE); expr != "" {
			rate := defaultTFRateBytesPerSec
			if raw := os.Getenv(envTFRateBPS); raw != "" {
				if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n > 0 {
					rate = n
				}
			}
			if err := m.SetTFInbounds(expr, rate); err != nil {
				os.Stderr.WriteString("wlquota: tf inbounds disabled: " + err.Error() + "\n")
			}
		}
		m.Start()
		global = m
	})
	return global
}

// Shutdown flushes and stops the global manager (called on process exit).
func Shutdown() {
	if global != nil {
		global.Close()
	}
}

// New creates a manager without starting background loops.
func New(dir, inboundRE string) (*Manager, error) {
	re, err := regexp.Compile(inboundRE)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return nil, err
	}
	return &Manager{
		dir:   dir,
		re:    re,
		boot:  hex.EncodeToString(b[:]),
		stop:  make(chan struct{}),
		now:   time.Now,
		sleep: time.Sleep,
	}, nil
}

// SetFreeRules sets the comma-separated routing rule tags that are not charged.
func (m *Manager) SetFreeRules(list string) {
	free := make(map[string]bool)
	for _, t := range strings.Split(list, ",") {
		if t = strings.TrimSpace(t); t != "" {
			free[t] = true
		}
	}
	m.free = free
}

// IsFreeRule reports whether traffic routed by this rule tag is not charged.
func (m *Manager) IsFreeRule(tag string) bool { return m != nil && tag != "" && m.free[tag] }

// Gate holds a link's WL bytes until routing decides whether they are charged.
type Gate struct {
	mu    sync.Mutex
	state atomic.Int32 // 0 undecided, 1 charged, 2 free; written under mu
	held  [2]int64
	u     *user
}

// NewGate creates the gate for one link of email.
func (m *Manager) NewGate(email string) *Gate { return &Gate{u: m.user(email)} }

// Decide settles the link once; later calls are no-ops. free drops the held
// bytes and stops counting, otherwise the held bytes are charged.
func (g *Gate) Decide(free bool) {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.state.Load() != 0 {
		return
	}
	if free {
		g.state.Store(2)
		g.held = [2]int64{}
		return
	}
	g.state.Store(1)
	g.u.pending[DirUp].Add(g.held[DirUp])
	g.u.pending[DirDown].Add(g.held[DirDown])
	g.held = [2]int64{}
}

// admit returns true when n should be charged now; while undecided the bytes
// are held, after a free decision they are dropped.
func (g *Gate) admit(dir int, n int64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	switch g.state.Load() {
	case 0:
		g.held[dir] += n
		return false
	case 1:
		return true
	default:
		return false
	}
}

// Boot is the id of this process's journal entries.
func (m *Manager) Boot() string { return m.boot }

// IsWL reports whether an inbound tag is a whitelist inbound.
func (m *Manager) IsWL(tag string) bool { return m != nil && tag != "" && m.re.MatchString(tag) }

// SetTFInbounds enables the free-but-capped class: inbound tags matching expr
// are never charged and are paced at rate bytes/sec per user. A negative or
// zero rate disables pacing but keeps the class free.
func (m *Manager) SetTFInbounds(expr string, rate int64) error {
	re, err := regexp.Compile(expr)
	if err != nil {
		return err
	}
	m.tfRe = re
	m.tfRate.Store(rate)
	return nil
}

// IsTF reports whether an inbound tag belongs to the free-but-capped class.
func (m *Manager) IsTF(tag string) bool { return m != nil && m.tfRe != nil && tag != "" && m.tfRe.MatchString(tag) }

// TFCounter is a per-link counter for the free-but-capped class: it feeds the
// stock counter and paces the link, but its bytes are never added to the WL
// journal and never spend the allowance.
func (m *Manager) TFCounter(base stats.Counter, email string, dir int) stats.Counter {
	return &teeCounter{base: base, m: m, u: m.user(email), dir: dir, l: &link{}, fixedRate: m.tfRate.Load()}
}

func (m *Manager) user(email string) *user {
	if v, ok := m.users.Load(email); ok {
		return v.(*user)
	}
	v, _ := m.users.LoadOrStore(email, &user{email: email})
	return v.(*user)
}

// Counter wraps the stock per-user counter (which may be nil) so that every
// Add also lands in the WL accounting of email in the given direction. One
// Counter is created per link, so throttling can share the rate fairly between
// the user's connections.
func (m *Manager) Counter(base stats.Counter, email string, dir int) stats.Counter {
	return &teeCounter{base: base, m: m, u: m.user(email), dir: dir, l: &link{}}
}

// GatedCounter is Counter whose WL bytes wait for gate's routing decision.
func (m *Manager) GatedCounter(base stats.Counter, email string, dir int, gate *Gate) stats.Counter {
	return &teeCounter{base: base, m: m, u: m.user(email), dir: dir, l: &link{}, gate: gate}
}

type teeCounter struct {
	base stats.Counter
	m    *Manager
	u    *user
	dir  int
	l    *link
	gate *Gate
	// fixedRate > 0 marks a free-class counter: bytes are paced at this rate
	// and never charged.
	fixedRate int64
}

func (c *teeCounter) Value() int64 {
	if c.base != nil {
		return c.base.Value()
	}
	return c.u.pending[c.dir].Load()
}

func (c *teeCounter) Set(v int64) int64 {
	if c.base != nil {
		return c.base.Set(v)
	}
	return 0
}

func (c *teeCounter) Add(n int64) int64 {
	var r int64
	if c.base != nil {
		r = c.base.Add(n)
	}
	if n <= 0 {
		return r
	}
	if c.fixedRate > 0 {
		// Free-but-capped class: no gate, no journal, no allowance impact.
		c.m.throttleFixed(c.u, c.l, c.dir, n, c.fixedRate)
		return r
	}
	if c.gate != nil && c.gate.state.Load() != 1 && !c.gate.admit(c.dir, n) {
		return r // held until routing decides, or a free rule
	}
	c.u.pending[c.dir].Add(n)
	c.m.throttle(c.u, c.l, c.dir, n)
	return r
}

// Throttled reports whether email is currently slowed down.
func (m *Manager) Throttled(email string) bool {
	if m.rate.Load() <= 0 || !m.policyLive.Load() {
		return false
	}
	v, ok := m.users.Load(email)
	if !ok {
		return false
	}
	u := v.(*user)
	return u.hasLease.Load() && u.remaining() <= 0
}

// throttle blocks the caller (which is about to hand n bytes on, or has just
// read them) long enough to keep the user's WL rate at the policy rate in that
// direction. The rate is split between the user's connections active in
// ActiveWindow, each
// connection keeping its own schedule, so a small Telegram message on one
// connection is not stuck behind a big download on another.
func (m *Manager) throttle(u *user, l *link, dir int, n int64) {
	rate := m.rate.Load()
	if rate <= 0 || !m.policyLive.Load() || !u.hasLease.Load() {
		return
	}
	// Only the part of n past the allowance is slowed down.
	over := -u.remaining()
	if over <= 0 {
		return
	}
	if n > over {
		n = over
	}
	now := m.now()
	u.mu.Lock()
	active := u.active[dir]
	if active == nil {
		active = make(map[*link]time.Time)
		u.active[dir] = active
	}
	active[l] = now
	k := int64(0)
	for x, t := range active {
		if now.Sub(t) > ActiveWindow {
			delete(active, x)
			continue
		}
		k++
	}
	u.mu.Unlock()

	share := rate / k
	if share < 1 {
		share = 1
	}
	burst := time.Duration(BurstBytes * int64(time.Second) / share)
	cost := time.Duration(n * int64(time.Second) / share)

	l.mu.Lock()
	if floor := now.Add(-burst); l.next.Before(floor) {
		l.next = floor
	}
	l.next = l.next.Add(cost)
	wait := l.next.Sub(now)
	l.mu.Unlock()
	if wait > 0 {
		m.sleep(wait)
	}
}

// throttleFixed is throttle for the free-but-capped class. It does not depend
// on the policy or on a lease: every link of the class is paced at rate
// bytes/sec, shared fairly between the user's live connections in this class.
func (m *Manager) throttleFixed(u *user, l *link, dir int, n int64, rate int64) {
	if rate <= 0 || n <= 0 {
		return
	}
	now := m.now()
	u.mu.Lock()
	active := u.activeTF[dir]
	if active == nil {
		active = make(map[*link]time.Time)
		u.activeTF[dir] = active
	}
	active[l] = now
	k := int64(0)
	for x, t := range active {
		if now.Sub(t) > ActiveWindow {
			delete(active, x)
			continue
		}
		k++
	}
	u.mu.Unlock()

	share := rate / k
	if share < 1 {
		share = 1
	}
	burst := time.Duration(BurstBytes * int64(time.Second) / share)
	cost := time.Duration(n * int64(time.Second) / share)

	l.mu.Lock()
	if floor := now.Add(-burst); l.next.Before(floor) {
		l.next = floor
	}
	l.next = l.next.Add(cost)
	wait := l.next.Sub(now)
	l.mu.Unlock()
	if wait > 0 {
		m.sleep(wait)
	}
}

// Start runs the flush and policy loops.
func (m *Manager) Start() {
	m.loadPolicy()
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		ft := time.NewTicker(FlushInterval)
		pt := time.NewTicker(PolicyInterval)
		defer ft.Stop()
		defer pt.Stop()
		for {
			select {
			case <-m.stop:
				return
			case <-ft.C:
				_ = m.Flush()
			case <-pt.C:
				m.loadPolicy()
			}
		}
	}()
}

// Close stops the loops and writes the last pending bytes.
func (m *Manager) Close() error {
	m.stopOnce.Do(func() { close(m.stop) })
	m.wg.Wait()
	return m.Flush()
}

// Flush moves every user's pending bytes into one journal entry.
func (m *Manager) Flush() error {
	m.flushMu.Lock()
	defer m.flushMu.Unlock()

	taken := make(map[string][2]int64)
	m.users.Range(func(k, v any) bool {
		u := v.(*user)
		up := u.pending[DirUp].Swap(0)
		down := u.pending[DirDown].Swap(0)
		if up != 0 || down != 0 {
			taken[k.(string)] = [2]int64{up, down}
			// Keep the bytes visible to remaining() while they move from
			// pending to unacked.
			u.unacked.Add(up + down)
		}
		return true
	})
	if len(taken) == 0 {
		return nil
	}
	e := Entry{Boot: m.boot, Seq: m.seq + 1, TS: m.now().Unix(), Users: taken}
	if err := m.appendJournal(&e); err != nil {
		// Put the bytes back: they will go out with the next flush.
		for email, b := range taken {
			u := m.user(email)
			u.pending[DirUp].Add(b[DirUp])
			u.pending[DirDown].Add(b[DirDown])
			u.unacked.Add(-(b[DirUp] + b[DirDown]))
		}
		return err
	}
	m.seq = e.Seq
	m.ring = append(m.ring, e)
	if len(m.ring) > maxRing {
		m.ring = append(m.ring[:0:0], m.ring[len(m.ring)-maxRing:]...)
	}
	return nil
}

func (m *Manager) appendJournal(e *Entry) error {
	line, err := json.Marshal(e)
	if err != nil {
		return err
	}
	line = append(line, '\n')

	lock, err := os.OpenFile(filepath.Join(m.dir, LockName), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := lockFile(lock); err != nil {
		return err
	}
	defer unlockFile(lock)

	f, err := os.OpenFile(filepath.Join(m.dir, JournalName), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(line); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func (m *Manager) loadPolicy() {
	path := filepath.Join(m.dir, PolicyName)
	st, err := os.Stat(path)
	if err != nil {
		m.policyLive.Store(false)
		return
	}
	fresh := m.now().Sub(st.ModTime()) <= PolicyMaxAge
	m.policyLive.Store(fresh)
	if st.ModTime().Equal(m.policyMod) {
		return
	}
	f, err := os.Open(path)
	if err != nil {
		return
	}
	var p Policy
	err = json.NewDecoder(bufio.NewReader(f)).Decode(&p)
	f.Close()
	if err != nil {
		return
	}
	m.policyMod = st.ModTime()
	m.ApplyPolicy(&p)
	m.policyLive.Store(fresh)
}

// ApplyPolicy installs leases. Journal entries the collector has not seen yet
// (after p.AckedSeq of this boot, or all of this boot if the policy names an
// older boot) are subtracted again locally, so bytes are never forgiven.
func (m *Manager) ApplyPolicy(p *Policy) {
	m.flushMu.Lock()
	defer m.flushMu.Unlock()

	acked := uint64(0)
	if p.Boot == m.boot {
		acked = p.AckedSeq
	}
	keep := m.ring[:0]
	unacked := make(map[string]int64)
	for _, e := range m.ring {
		if e.Seq <= acked {
			continue
		}
		keep = append(keep, e)
		for email, b := range e.Users {
			unacked[email] += b[DirUp] + b[DirDown]
		}
	}
	m.ring = keep

	m.users.Range(func(k, v any) bool {
		u := v.(*user)
		email := k.(string)
		u.unacked.Store(unacked[email])
		if lease, ok := p.Users[email]; ok {
			u.lease.Store(lease)
			u.hasLease.Store(true)
		} else {
			u.hasLease.Store(false)
		}
		return true
	})
	for email, lease := range p.Users {
		if _, ok := m.users.Load(email); ok {
			continue
		}
		u := m.user(email)
		u.unacked.Store(unacked[email])
		u.lease.Store(lease)
		u.hasLease.Store(true)
	}
	m.rate.Store(p.ThrottleBytesPerSec)
	m.policyLive.Store(true)
}

// Snapshot returns pending (not yet journaled) bytes per user, for tests and
// diagnostics.
func (m *Manager) Snapshot() map[string][2]int64 {
	out := make(map[string][2]int64)
	m.users.Range(func(k, v any) bool {
		u := v.(*user)
		out[k.(string)] = [2]int64{u.pending[DirUp].Load(), u.pending[DirDown].Load()}
		return true
	})
	return out
}

// ReadJournal parses a journal file (used by tests and tools).
func ReadJournal(path string) ([]Entry, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []Entry
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	for sc.Scan() {
		var e Entry
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			return out, err
		}
		out = append(out, e)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out, sc.Err()
}

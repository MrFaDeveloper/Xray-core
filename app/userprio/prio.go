// Package userprio shapes user throughput by subscription priority when the
// node runs out of capacity.
//
// It is a DropConnect addition switched on by an environment variable, so a
// node without it behaves exactly like stock Xray:
//
//	XRAY_PRIO_STATE_DIR  directory holding policy.json (enables the feature);
//	                     falls back to XRAY_WL_STATE_DIR when unset, because on
//	                     DropConnect nodes the two features share one control
//	                     directory and one policy file.
//
// The policy lives in the same `policy.json` the wlquota module reads — its
// optional `prio` object (written by the panel sidecar through the node
// agent). A missing, stale or malformed section keeps the feature passive:
// bytes are metered but nobody is ever throttled (fail-open).
//
// How the shaping works:
//
//   - Every byte moving through the dispatcher's per-user counters is metered
//     per direction (uplink = user → remote, downlink = remote → user). A
//     tick loop folds the metered bytes into a per-user demand estimate
//     (EWMA over DemandWindowSeconds, in bytes per second, both directions).
//   - In mode "auto" congestion engages when the total demand stays above
//     `engage_pct` of the node capacity for `engage_seconds`, and disengages
//     after it stays below `disengage_pct` for `disengage_seconds`. In mode
//     "on" the shaping is always active; in mode "off" only metering runs.
//   - While engaged, the capacity is distributed by a demand-capped weighted
//     waterfall: a user's share is `capacity * weight / Σweights`, users whose
//     demand is below their share keep it untouched and their unused part is
//     re-split among the rest. With total demand within capacity nobody is
//     limited at all. Higher weight wins under load, so Start < Plus < Max by
//     configuration (the weights themselves come from the sidecar).
//   - A share-capped user never drops below `floor_bytes_per_sec` (a slow but
//     usable connection); exempt users are never limited: their demand is
//     removed from the pool first, the rest splits what remains.
//
// Enforcement piggybacks on the same counter Add calls the stock per-user
// counters use: when a user is capped, the Add path sleeps long enough to
// hold the user's combined uplink+downlink rate at the cap, shared fairly
// between the user's live connections (each keeps its own schedule, so a
// small message is not stuck behind a big download).
package userprio

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/features/stats"
)

const (
	envStateDir    = "XRAY_PRIO_STATE_DIR"
	envFallbackDir = "XRAY_WL_STATE_DIR"

	// PolicyName is the shared policy file (same one wlquota reads).
	PolicyName = "policy.json"

	// PolicyInterval is how often policy.json is checked for changes.
	PolicyInterval = 2 * time.Second
	// PolicyMaxAge: an older policy is ignored (fail-open) — a dead sidecar
	// must not keep shaping decisions frozen.
	PolicyMaxAge = 15 * time.Minute
	// ActiveWindow: a connection that moved bytes this recently shares the cap.
	ActiveWindow = 2 * time.Second

	// Directions: [uplink, downlink].
	DirUp   = 0
	DirDown = 1
)

var (
	// TickInterval is how often demand is folded and caps recomputed.
	TickInterval = time.Second
	// DefaultBurst is the user-level free credit a capped user may spend
	// before waiting (refills at the cap rate).
	DefaultBurst int64 = 64 << 10
)

// Params is the `prio` object of policy.json after decoding. Users maps
// email → weight; a weight of -1 marks an exempt user (never limited).
type Params struct {
	Mode                string           `json:"mode"`
	CapacityBytesPerSec int64            `json:"capacity_bytes_per_sec"`
	EngagePct           int64            `json:"engage_pct"`
	DisengagePct        int64            `json:"disengage_pct"`
	EngageSeconds       int              `json:"engage_seconds"`
	DisengageSeconds    int              `json:"disengage_seconds"`
	DemandWindowSeconds int              `json:"demand_window_seconds"`
	FloorBytesPerSec    int64            `json:"floor_bytes_per_sec"`
	DefaultWeight       int64            `json:"default_weight"`
	DenyNewBelowWeight  int64            `json:"deny_new_below_weight"`
	BurstBytes          int64            `json:"burst_bytes"`
	Users               map[string]int64 `json:"users"`
	ExemptUsers         []string         `json:"exempt_users"`
}

// resolved holds the effective, clamped policy.
type resolved struct {
	mode                int // 0 = off, 1 = on, 2 = auto
	capacity            int64
	engagePct           int64
	disengagePct        int64
	engageSeconds       int
	disengageSeconds    int
	demandWindowSeconds int
	floor               int64
	defaultWeight       int64
	denyNewBelow        int64
	burst               int64
	users               map[string]int64 // email → weight (-1 exempt)
}

type user struct {
	email string

	pending [2]atomic.Int64 // bytes metered in the current tick window
	demand  [2]atomic.Int64 // EWMA bytes per second

	weight atomic.Int64 // from the policy, -1 exempt
	exempt atomic.Bool
	cap    atomic.Int64 // combined rate cap, 0 = unlimited

	mu       sync.Mutex
	active   map[*link]time.Time // links that moved bytes within ActiveWindow
	tokens   int64               // user-level free-credit bucket, bytes
	tokensAt time.Time           // when tokens were last refilled
}

func (u *user) demandTotal() int64 { return u.demand[DirUp].Load() + u.demand[DirDown].Load() }

type link struct {
	mu   sync.Mutex
	next time.Time
}

// candidate is one active user during a tick, with its total demand.
type candidate struct {
	u *user
	d int64
	w int64
}

// Manager is the process-wide priority shaper.
type Manager struct {
	dir string

	users  sync.Map // email → *user
	params atomic.Pointer[resolved]
	live   atomic.Bool // policy file is fresh

	engaged atomic.Bool
	engSecs atomic.Int64 // sustained seconds above/below the thresholds
	disSecs atomic.Int64

	policyMod time.Time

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
			dir = os.Getenv(envFallbackDir)
		}
		if dir == "" {
			return
		}
		m := New(dir)
		m.Start()
		global = m
	})
	return global
}

// Shutdown stops the global manager (called on process exit).
func Shutdown() {
	if global != nil {
		global.Close()
	}
}

// New creates a manager without starting the background loop.
func New(dir string) *Manager {
	return &Manager{
		dir:   dir,
		stop:  make(chan struct{}),
		now:   time.Now,
		sleep: time.Sleep,
	}
}

// Start runs the tick and policy loops.
func (m *Manager) Start() {
	m.loadPolicy()
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		tt := time.NewTicker(TickInterval)
		pt := time.NewTicker(PolicyInterval)
		defer tt.Stop()
		defer pt.Stop()
		for {
			select {
			case <-m.stop:
				return
			case <-tt.C:
				m.tick()
			case <-pt.C:
				m.loadPolicy()
			}
		}
	}()
}

// Close stops the background loop.
func (m *Manager) Close() error {
	m.stopOnce.Do(func() { close(m.stop) })
	m.wg.Wait()
	return nil
}

func (m *Manager) user(email string) *user {
	if v, ok := m.users.Load(email); ok {
		return v.(*user)
	}
	u := &user{email: email, active: make(map[*link]time.Time)}
	// A user seen for the first time between policy updates gets the current
	// policy's view right away instead of waiting for the next reload.
	if p := m.params.Load(); p != nil {
		if w, ok := p.users[email]; ok {
			u.weight.Store(w)
			u.exempt.Store(w < 0)
		} else {
			u.weight.Store(p.defaultWeight)
		}
	}
	v, _ := m.users.LoadOrStore(email, u)
	return v.(*user)
}

// Counter wraps the downstream counter chain (stock per-user counter, possibly
// already wrapped by wlquota) so that every Add also feeds the priority
// metering and, when the user is capped, paces the bytes. One Counter is
// created per link and direction, so the cap is shared fairly between the
// user's live connections.
func (m *Manager) Counter(base stats.Counter, email string, dir int) stats.Counter {
	return &prioCounter{base: base, m: m, u: m.user(email), dir: dir, l: &link{}}
}

type prioCounter struct {
	base stats.Counter
	m    *Manager
	u    *user
	dir  int
	l    *link
}

func (c *prioCounter) Value() int64 {
	if c.base != nil {
		return c.base.Value()
	}
	return 0
}

func (c *prioCounter) Set(v int64) int64 {
	if c.base != nil {
		return c.base.Set(v)
	}
	return 0
}

func (c *prioCounter) Add(n int64) int64 {
	var r int64
	if c.base != nil {
		r = c.base.Add(n)
	}
	if n <= 0 {
		return r
	}
	c.u.pending[c.dir].Add(n)
	c.m.throttle(c.u, c.l, n)
	return r
}

// throttle paces n bytes to keep the user's combined rate at their cap. The
// cap is split between the user's links active within ActiveWindow; each link
// keeps its own schedule, so a small Telegram message on one connection is not
// stuck behind a big download on another.
// throttle paces n bytes to keep the user's combined rate at their cap.
//
// Two mechanisms compose:
//
//   - A user-level token bucket bounds the total free credit to `burst` bytes
//     and refills at the cap rate. It is what makes short-lived connections
//     unable to farm a fresh burst per request: XHTTP (and any transport that
//     rotates dispatcher links) creates new schedules constantly, so credit
//     must live on the user, not on the link.
//   - A per-link schedule splits the cap fairly between the links active
//     within ActiveWindow: each pays its bytes at share = cap/k, so a small
//     Telegram message on one connection is not stuck behind a big download
//     on another. Within budget the bucket never owes and the link schedule
//     is the only pacer; over budget both waits apply.
func (m *Manager) throttle(u *user, l *link, n int64) {
	rate := u.cap.Load()
	if rate <= 0 {
		return
	}
	burst := DefaultBurst
	if p := m.params.Load(); p != nil && p.burst > 0 {
		burst = p.burst
	}

	now := m.now()
	var bucketWait time.Duration
	u.mu.Lock()
	if u.active == nil {
		u.active = make(map[*link]time.Time)
	}
	u.active[l] = now
	k := int64(0)
	for x, t := range u.active {
		if now.Sub(t) > ActiveWindow {
			delete(u.active, x)
			continue
		}
		k++
	}
	// user-level credit: refill since the last touch, cap at burst, pay n
	if u.tokensAt.IsZero() {
		u.tokensAt = now
		u.tokens = burst
	} else if elapsed := now.Sub(u.tokensAt); elapsed > 0 {
		u.tokens += int64(elapsed.Seconds() * float64(rate))
		if u.tokens > burst {
			u.tokens = burst
		}
		u.tokensAt = now
	}
	u.tokens -= n
	if u.tokens < 0 {
		bucketWait = time.Duration(-u.tokens) * time.Second / time.Duration(rate)
	}
	u.mu.Unlock()

	share := rate / k
	if share < 1 {
		share = 1
	}
	burstAt := time.Duration(burst * int64(time.Second) / share)
	cost := time.Duration(n * int64(time.Second) / share)

	var linkWait time.Duration
	l.mu.Lock()
	if floorAt := now.Add(-burstAt); l.next.Before(floorAt) {
		l.next = floorAt
	}
	l.next = l.next.Add(cost)
	linkWait = l.next.Sub(now)
	l.mu.Unlock()

	if wait := max(linkWait, bucketWait); wait > 0 {
		m.sleep(wait)
	}
}

// DenyNew reports whether a new connection of the user should be refused
// because the node is congested and the user's weight is below the configured
// deny threshold. Exempt users and idle stretches always pass.
func (m *Manager) DenyNew(email string) bool {
	if m == nil {
		return false
	}
	p := m.params.Load()
	if p == nil || p.denyNewBelow <= 0 || !m.engaged.Load() {
		return false
	}
	v, ok := m.users.Load(email)
	if !ok {
		return p.defaultWeight < p.denyNewBelow
	}
	u := v.(*user)
	if u.exempt.Load() {
		return false
	}
	return u.weight.Load() < p.denyNewBelow
}

// tick folds metered bytes into per-user demand, runs the congestion state
// machine and recomputes the caps.
func (m *Manager) tick() {
	// Metering always runs, even with no policy: the demand estimate is what
	// lets mode "auto" engage the moment a policy appears.
	p := m.params.Load()
	live := m.live.Load()

	window := 5
	if p != nil && p.demandWindowSeconds > 0 {
		window = p.demandWindowSeconds
	}
	tickSecs := float64(TickInterval) / float64(time.Second)
	alpha := tickSecs / float64(window)
	if alpha <= 0 || alpha > 1 {
		alpha = 1
	}

	var active []candidate
	total := int64(0)
	m.users.Range(func(_, v any) bool {
		u := v.(*user)
		var rate [2]float64
		for d := range u.pending {
			b := u.pending[d].Swap(0)
			rate[d] = float64(b) / tickSecs
		}
		for d := range u.demand {
			prev := float64(u.demand[d].Load())
			cur := prev + alpha*(rate[d]-prev)
			if cur < 1 {
				cur = 0 // snap tiny tails to zero
			}
			u.demand[d].Store(int64(cur))
		}
		d := u.demandTotal()
		if d > 0 {
			active = append(active, candidate{u: u, d: d})
			total += d
		}
		return true
	})

	if p == nil || !live {
		m.setEngaged(false, "policy missing or stale")
		return
	}
	switch p.mode {
	case 1: // on
		m.setEngaged(true, "always-on shaping")
	case 2: // auto
		if p.capacity <= 0 {
			m.setEngaged(false, "capacity not set")
			return
		}
		engage := p.capacity * p.engagePct / 100
		disengage := p.capacity * p.disengagePct / 100
		if !m.engaged.Load() {
			if total >= engage {
				s := m.engSecs.Add(int64(TickInterval / time.Second))
				m.disSecs.Store(0)
				if int(s) >= p.engageSeconds {
					m.setEngaged(true, "total demand "+humanBytes(total)+"/s ≥ "+humanBytes(engage)+"/s for "+strconv.Itoa(p.engageSeconds)+"s")
				}
			} else {
				m.engSecs.Store(0)
			}
		} else {
			if total <= disengage {
				s := m.disSecs.Add(int64(TickInterval / time.Second))
				m.engSecs.Store(0)
				if int(s) >= p.disengageSeconds {
					m.setEngaged(false, "total demand "+humanBytes(total)+"/s ≤ "+humanBytes(disengage)+"/s for "+strconv.Itoa(p.disengageSeconds)+"s")
				}
			} else {
				m.disSecs.Store(0)
			}
		}
	default: // off
		m.setEngaged(false, "")
		return
	}

	if !m.engaged.Load() {
		return
	}
	m.applyCaps(p, active)
}

func (m *Manager) setEngaged(v bool, reason string) {
	if m.engaged.Swap(v) == v {
		return
	}
	m.engSecs.Store(0)
	m.disSecs.Store(0)
	if v {
		errors.LogInfo(context.Background(), "userprio: engaged ("+reason+")")
		return
	}
	m.clearCaps()
	if reason != "" {
		errors.LogInfo(context.Background(), "userprio: disengaged ("+reason+")")
	}
}

// clearCaps lifts every cap. While idle, throttle's fast branch makes the
// path effectively free.
func (m *Manager) clearCaps() {
	m.users.Range(func(_, v any) bool {
		v.(*user).cap.Store(0)
		return true
	})
}

// applyCaps distributes the capacity over the active users by a demand-capped
// weighted waterfall. Exempt users are removed from the pool first: their
// demand leaves the capacity, the rest splits what remains. Users capped by
// their share never drop below the policy floor so a squeezed user keeps a
// usable connection; users whose demand is below their share are untouched.
func (m *Manager) applyCaps(p *resolved, active []candidate) {
	// Start clean: caps are recomputed from scratch every tick, so a user
	// that went idle this tick is not held by last tick's cap.
	m.clearCaps()

	pool := make([]candidate, 0, len(active))
	left := p.capacity
	for _, c := range active {
		if c.u.exempt.Load() {
			left -= c.d
			continue
		}
		w := c.u.weight.Load()
		if w < 0 {
			w = 0
		}
		pool = append(pool, candidate{u: c.u, d: c.d, w: w})
	}
	if left < 0 {
		left = 0
	}

	// floorable marks users limited by their share: only they get the floor
	// guarantee, a user capped at its own demand is already at its natural
	// rate and must not be raised above it.
	floorable := make(map[*user]bool)
	for len(pool) > 0 {
		wsum := int64(0)
		for _, c := range pool {
			wsum += c.w
		}
		if wsum <= 0 {
			for _, c := range pool {
				c.u.cap.Store(p.floor)
				floorable[c.u] = true
			}
			break
		}
		shareOf := func(w int64) int64 { return left * w / wsum }
		overSum := int64(0)
		nOver := 0
		for _, c := range pool {
			if c.d < shareOf(c.w) {
				nOver++
				overSum += c.d
			}
		}
		if nOver == 0 {
			for _, c := range pool {
				c.u.cap.Store(shareOf(c.w))
				floorable[c.u] = true
			}
			break
		}
		rest := pool[:0]
		for _, c := range pool {
			if c.d < shareOf(c.w) {
				c.u.cap.Store(c.d)
				left -= c.d
				continue
			}
			rest = append(rest, c)
		}
		pool = rest
		if left < 0 {
			left = 0
		}
	}

	for u := range floorable {
		if c := u.cap.Load(); c < p.floor {
			u.cap.Store(p.floor)
		}
	}
}

// Snapshot is the current shaping state, for tests and diagnostics.
type UserState struct {
	Weight     int64
	Exempt     bool
	DemandUp   int64
	DemandDown int64
	Cap        int64
}

func (m *Manager) Snapshot() map[string]UserState {
	out := make(map[string]UserState)
	m.users.Range(func(k, v any) bool {
		u := v.(*user)
		out[k.(string)] = UserState{
			Weight:     u.weight.Load(),
			Exempt:     u.exempt.Load(),
			DemandUp:   u.demand[DirUp].Load(),
			DemandDown: u.demand[DirDown].Load(),
			Cap:        u.cap.Load(),
		}
		return true
	})
	return out
}

// TotalDemand sums the current demand estimates of all users, bytes per second.
func (m *Manager) TotalDemand() int64 {
	total := int64(0)
	m.users.Range(func(_, v any) bool {
		total += v.(*user).demandTotal()
		return true
	})
	return total
}

// Engaged reports whether congestion shaping is currently active.
func (m *Manager) Engaged() bool { return m != nil && m.engaged.Load() }

// loadPolicy re-reads the shared policy file and applies its `prio` object.
func (m *Manager) loadPolicy() {
	path := filepath.Join(m.dir, PolicyName)
	st, err := os.Stat(path)
	if err != nil {
		m.live.Store(false)
		return
	}
	fresh := m.now().Sub(st.ModTime()) <= PolicyMaxAge
	m.live.Store(fresh)
	if st.ModTime().Equal(m.policyMod) {
		return
	}
	f, err := os.Open(path)
	if err != nil {
		return
	}
	var file struct {
		Prio *Params `json:"prio"`
	}
	err = json.NewDecoder(bufio.NewReader(f)).Decode(&file)
	f.Close()
	if err != nil {
		errors.LogWarning(context.Background(), "userprio: unreadable policy: "+err.Error())
		return
	}
	m.policyMod = st.ModTime()
	if file.Prio == nil {
		m.params.Store(nil)
		return
	}
	m.ApplyPolicy(file.Prio)
}

// ApplyPolicy resolves and installs a policy, refreshing every known user's
// weight and exempt flag (users absent from the policy fall back to the
// default weight).
func (m *Manager) ApplyPolicy(p *Params) {
	r := resolve(p)
	m.params.Store(r)

	for email, w := range r.users {
		u := m.user(email)
		u.weight.Store(w)
		u.exempt.Store(w < 0)
	}
	m.users.Range(func(k, v any) bool {
		u := v.(*user)
		w, ok := r.users[k.(string)]
		if !ok {
			w = r.defaultWeight
		}
		u.weight.Store(w)
		u.exempt.Store(w < 0)
		return true
	})
}

// resolve normalizes the wire policy into effective values.
func resolve(p *Params) *resolved {
	r := &resolved{
		capacity:            p.CapacityBytesPerSec,
		engagePct:           p.EngagePct,
		disengagePct:        p.DisengagePct,
		engageSeconds:       p.EngageSeconds,
		disengageSeconds:    p.DisengageSeconds,
		demandWindowSeconds: p.DemandWindowSeconds,
		floor:               p.FloorBytesPerSec,
		defaultWeight:       p.DefaultWeight,
		denyNewBelow:        p.DenyNewBelowWeight,
		burst:               p.BurstBytes,
		users:               make(map[string]int64, len(p.Users)+len(p.ExemptUsers)),
	}
	switch p.Mode {
	case "on":
		r.mode = 1
	case "auto":
		r.mode = 2
	default:
		r.mode = 0
	}
	if r.engagePct <= 0 {
		r.engagePct = 85
	}
	if r.engagePct > 100 {
		r.engagePct = 100
	}
	if r.disengagePct <= 0 {
		r.disengagePct = 70
	}
	if r.disengagePct > r.engagePct {
		r.disengagePct = r.engagePct
	}
	if r.engageSeconds <= 0 {
		r.engageSeconds = 10
	}
	if r.disengageSeconds <= 0 {
		r.disengageSeconds = 30
	}
	if r.demandWindowSeconds <= 0 {
		r.demandWindowSeconds = 5
	}
	if r.floor < 0 {
		r.floor = 0
	}
	if r.floor == 0 {
		// A policy without an explicit floor gets the humanitarian minimum:
		// a squeezed user keeps a 64 kbit/s-class connection. 0 would let a
		// zero-weight user stall completely once the pool is exhausted.
		r.floor = 8000
	}
	if r.burst <= 0 {
		r.burst = DefaultBurst
	}
	for email, w := range p.Users {
		if email == "" {
			continue
		}
		if w < 0 {
			w = -1
		}
		r.users[email] = w
	}
	for _, email := range p.ExemptUsers {
		if email == "" {
			continue
		}
		r.users[email] = -1
	}
	return r
}

// humanBytes formats a bytes-per-second value for log lines.
func humanBytes(v int64) string {
	const unit = 1024
	if v < unit {
		return strconv.FormatInt(v, 10) + " B"
	}
	div, exp := int64(unit), 0
	for n := v / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	val := float64(v) / float64(div)
	suffix := []string{"KiB", "MiB", "GiB", "TiB", "PiB"}[exp]
	return strconv.FormatFloat(val, 'f', 1, 64) + " " + suffix
}

package userprio

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// fakeClock drives the manager deterministically.
type fakeClock struct {
	nowMu sync.Mutex
	t     time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{t: time.Unix(1_700_000_000, 0)} }

func (c *fakeClock) Now() time.Time {
	c.nowMu.Lock()
	defer c.nowMu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.nowMu.Lock()
	defer c.nowMu.Unlock()
	c.t = c.t.Add(d)
}

// noopSleep does not block.
func noopSleep(time.Duration) {}

func newTestManager(dir string) (*Manager, *fakeClock) {
	c := newFakeClock()
	m := New(dir)
	m.now = c.Now
	m.sleep = noopSleep
	return m, c
}

func writePolicy(t *testing.T, dir string, p *Params) {
	t.Helper()
	if p == nil {
		// policy.json without a prio section
		b, _ := json.Marshal(map[string]any{"v": 1, "users": map[string]int64{}})
		if err := os.WriteFile(filepath.Join(dir, PolicyName), b, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	b, err := json.Marshal(map[string]any{"v": 1, "users": map[string]int64{}, "prio": p})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, PolicyName), b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func feed(m *Manager, email string, dir int, bytes int64) {
	m.Counter(nil, email, dir).Add(bytes)
}

// setDemand fixes a user's demand estimate directly (bytes per second), so
// waterfall tests assert exact math without waiting for the EWMA to converge.
func setDemand(m *Manager, email string, up, down int64) {
	m.user(email).demand[DirUp].Store(up)
	m.user(email).demand[DirDown].Store(down)
}

// shapeNow runs the cap computation over the current demand values, as the
// tick does after folding.
func shapeNow(m *Manager) map[string]int64 {
	var active []candidate
	m.users.Range(func(_, v any) bool {
		u := v.(*user)
		if d := u.demandTotal(); d > 0 {
			active = append(active, candidate{u: u, d: d})
		}
		return true
	})
	if p := m.params.Load(); p != nil {
		m.applyCaps(p, active)
	}
	out := map[string]int64{}
	for email, s := range m.Snapshot() {
		out[email] = s.Cap
	}
	return out
}

// ---------------------------------------------------------------- policy

func TestResolveDefaults(t *testing.T) {
	r := resolve(&Params{Mode: "auto", CapacityBytesPerSec: 1_000_000})
	if r.mode != 2 {
		t.Fatalf("mode = %d, want 2", r.mode)
	}
	if r.engagePct != 85 || r.disengagePct != 70 {
		t.Fatalf("pcts = %d/%d, want 85/70", r.engagePct, r.disengagePct)
	}
	if r.engageSeconds != 10 || r.disengageSeconds != 30 {
		t.Fatalf("seconds = %d/%d, want 10/30", r.engageSeconds, r.disengageSeconds)
	}
	if r.demandWindowSeconds != 5 {
		t.Fatalf("window = %d, want 5", r.demandWindowSeconds)
	}
	if r.burst != DefaultBurst {
		t.Fatalf("burst = %d, want %d", r.burst, DefaultBurst)
	}
}

func TestResolveExemptAndClamp(t *testing.T) {
	r := resolve(&Params{
		Mode:        "on",
		Users:       map[string]int64{"1": -5, "2": 3},
		ExemptUsers: []string{"3"},
	})
	if r.users["1"] != -1 || r.users["3"] != -1 || r.users["2"] != 3 {
		t.Fatalf("weights = %v", r.users)
	}
}

func TestPolicyFileNoPrioIsPassive(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	writePolicy(t, dir, nil)
	m.loadPolicy()
	if m.params.Load() != nil {
		t.Fatal("params must be nil without a prio section")
	}
	if m.Engaged() {
		t.Fatal("must stay disengaged")
	}
}

func TestPolicyLoadAndWeights(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	writePolicy(t, dir, &Params{
		Mode:                "auto",
		CapacityBytesPerSec: 1_000_000,
		Users:               map[string]int64{"100": 16, "200": 1},
	})
	m.loadPolicy()
	if !m.live.Load() {
		t.Fatal("policy must be live")
	}
	p := m.params.Load()
	if p == nil || p.capacity != 1_000_000 {
		t.Fatal("capacity not resolved")
	}
	s := m.Snapshot()
	if s["100"].Weight != 16 || s["200"].Weight != 1 {
		t.Fatalf("weights = %+v", s)
	}
}

func TestPolicyStaleIsPassive(t *testing.T) {
	dir := t.TempDir()
	m, clock := newTestManager(dir)
	writePolicy(t, dir, &Params{Mode: "on", CapacityBytesPerSec: 1_000_000})
	m.loadPolicy()
	m.tick()
	if !m.Engaged() {
		t.Fatal("mode on must engage")
	}
	// age the file past PolicyMaxAge
	old := clock.Now().Add(-PolicyMaxAge - time.Minute)
	if err := os.Chtimes(filepath.Join(dir, PolicyName), old, old); err != nil {
		t.Fatal(err)
	}
	m.loadPolicy()
	m.tick()
	if m.Engaged() {
		t.Fatal("stale policy must disengage (fail-open)")
	}
}

// ---------------------------------------------------------------- waterfall

func TestWaterfallWeights(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	writePolicy(t, dir, &Params{
		Mode:                "on",
		CapacityBytesPerSec: 100_000,
		FloorBytesPerSec:    1_000,
		Users:               map[string]int64{"start": 1, "plus": 6, "max": 16},
	})
	m.loadPolicy()

	// everyone saturates: shares split 1/6/16 of 100000 (wsum = 23)
	setDemand(m, "start", 0, 1_000_000)
	setDemand(m, "plus", 0, 1_000_000)
	setDemand(m, "max", 0, 1_000_000)
	caps := shapeNow(m)
	if caps["start"] != 4_347 {
		t.Fatalf("start cap = %d, want 4347", caps["start"])
	}
	if caps["plus"] != 26_086 {
		t.Fatalf("plus cap = %d, want 26086", caps["plus"])
	}
	if caps["max"] != 69_565 {
		t.Fatalf("max cap = %d, want 69565", caps["max"])
	}
}

func TestWaterfallDemandCapped(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	writePolicy(t, dir, &Params{
		Mode:                "on",
		CapacityBytesPerSec: 100_000,
		Users:               map[string]int64{"a": 1, "b": 1},
	})
	m.loadPolicy()

	// a wants 20k (below its share): a keeps it untouched, b takes the rest
	setDemand(m, "a", 0, 20_000)
	setDemand(m, "b", 0, 200_000)
	caps := shapeNow(m)
	if caps["a"] != 20_000 {
		t.Fatalf("a cap = %d, want 20000 (natural demand)", caps["a"])
	}
	if caps["b"] != 80_000 {
		t.Fatalf("b cap = %d, want 80000", caps["b"])
	}
}

func TestWaterfallTotalWithinCapacityUntouched(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	writePolicy(t, dir, &Params{
		Mode:                "on",
		CapacityBytesPerSec: 1_000_000,
		Users:               map[string]int64{"a": 1, "b": 1},
	})
	m.loadPolicy()

	setDemand(m, "a", 0, 400_000)
	setDemand(m, "b", 0, 300_000)
	caps := shapeNow(m)
	if caps["a"] != 400_000 || caps["b"] != 300_000 {
		t.Fatalf("caps = %+v, want natural demand (total within capacity)", caps)
	}
}

func TestWaterfallFloor(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	writePolicy(t, dir, &Params{
		Mode:                "on",
		CapacityBytesPerSec: 10_000,
		FloorBytesPerSec:    2_000,
		Users:               map[string]int64{"heavy": 100, "many1": 1, "many2": 1, "many3": 1, "many4": 1},
	})
	m.loadPolicy()

	setDemand(m, "heavy", 0, 100_000)
	for _, e := range []string{"many1", "many2", "many3", "many4"} {
		setDemand(m, e, 0, 100_000)
	}
	caps := shapeNow(m)
	// heavy: 10000*100/104 ≈ 9615; many* get ≈96 → floored to 2000
	if caps["many1"] != 2_000 {
		t.Fatalf("many1 cap = %d, want floor 2000", caps["many1"])
	}
	if caps["heavy"] <= caps["many1"] {
		t.Fatalf("heavy cap %d must exceed many cap %d", caps["heavy"], caps["many1"])
	}
}

func TestWaterfallExemptNotLimited(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	writePolicy(t, dir, &Params{
		Mode:                "on",
		CapacityBytesPerSec: 100_000,
		FloorBytesPerSec:    8_000,
		Users:               map[string]int64{"pay1": 1, "pay2": 1},
		ExemptUsers:         []string{"admin"},
	})
	m.loadPolicy()

	// admin hogs 300k of a 100k node; paying users split what is left (nothing)
	// and stay at the floor
	setDemand(m, "admin", 0, 300_000)
	setDemand(m, "pay1", 0, 100_000)
	setDemand(m, "pay2", 0, 100_000)
	caps := shapeNow(m)
	if caps["admin"] != 0 {
		t.Fatalf("admin cap = %d, want 0 (unlimited)", caps["admin"])
	}
	if caps["pay1"] != 8_000 || caps["pay2"] != 8_000 {
		t.Fatalf("pay caps = %d/%d, want floor 8000", caps["pay1"], caps["pay2"])
	}
}

func TestWaterfallUnknownUserDefaultWeight(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	writePolicy(t, dir, &Params{
		Mode:                "on",
		CapacityBytesPerSec: 100_000,
		DefaultWeight:       10,
		Users:               map[string]int64{"known": 1},
	})
	m.loadPolicy()

	setDemand(m, "known", 0, 100_000)
	setDemand(m, "ghost", 0, 100_000)
	caps := shapeNow(m)
	if caps["known"] != 9_090 {
		t.Fatalf("known cap = %d, want 9090", caps["known"])
	}
	if caps["ghost"] != 90_909 {
		t.Fatalf("ghost cap = %d, want 90909", caps["ghost"])
	}
}

func TestWeightZeroGetFloorOnly(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	writePolicy(t, dir, &Params{
		Mode:                "on",
		CapacityBytesPerSec: 100_000,
		FloorBytesPerSec:    4_000,
		Users:               map[string]int64{"max": 16, "trial": 0},
	})
	m.loadPolicy()

	setDemand(m, "max", 0, 200_000)
	setDemand(m, "trial", 0, 200_000)
	caps := shapeNow(m)
	if caps["trial"] != 4_000 {
		t.Fatalf("trial cap = %d, want floor 4000", caps["trial"])
	}
	if caps["max"] != 100_000 {
		t.Fatalf("max cap = %d, want full 100000", caps["max"])
	}
}

func TestWaterfallIdleUserNotCapped(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	writePolicy(t, dir, &Params{
		Mode:                "on",
		CapacityBytesPerSec: 100_000,
		Users:               map[string]int64{"a": 1, "b": 1},
	})
	m.loadPolicy()

	setDemand(m, "a", 0, 100_000)
	caps := shapeNow(m)
	if caps["a"] != 100_000 {
		t.Fatalf("a cap = %d, want 100000", caps["a"])
	}
	if caps["b"] != 0 {
		t.Fatalf("idle b cap = %d, want 0 (unlimited)", caps["b"])
	}
}

// ---------------------------------------------------------------- engagement

func TestAutoEngageHysteresis(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	writePolicy(t, dir, &Params{
		Mode:                "auto",
		CapacityBytesPerSec: 1_000_000,
		EngagePct:           10,
		DisengagePct:        5,
		EngageSeconds:       3,
		DisengageSeconds:    2,
		Users:               map[string]int64{"a": 1},
	})
	m.loadPolicy()

	// one 2 MB burst: EWMA rises 400k → 320k → 256k, above the 100k
	// threshold on every tick → engage exactly on the third sustained tick
	feed(m, "a", DirDown, 2_000_000)
	m.tick()
	m.tick()
	if m.Engaged() {
		t.Fatal("must not engage before 3 sustained seconds")
	}
	m.tick()
	if !m.Engaged() {
		t.Fatal("must engage on the third sustained tick")
	}

	// silence: EWMA decays below the 50k threshold; must stay engaged through
	// the disengage countdown (2 sustained ticks), then disengage
	for i := 0; i < 8; i++ {
		m.tick()
	}
	if !m.Engaged() {
		t.Fatal("must stay engaged while demand decays above threshold")
	}
	for {
		m.tick()
		if !m.Engaged() {
			break
		}
		if m.Snapshot()["a"].DemandDown == 0 && m.disSecs.Load() < 2 {
			t.Fatal("demand hit zero without disengaging in time")
		}
	}
	if d := m.Snapshot()["a"].Cap; d != 0 {
		t.Fatalf("cap after disengage = %d, want 0", d)
	}
}

func TestAutoNoEngageOnSpike(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	writePolicy(t, dir, &Params{
		Mode:                "auto",
		CapacityBytesPerSec: 1_000_000,
		EngagePct:           80,
		EngageSeconds:       3,
		Users:               map[string]int64{"a": 1},
	})
	m.loadPolicy()

	// one heavy tick then silence: EWMA peaks below the 800k threshold
	feed(m, "a", DirDown, 2_000_000)
	for i := 0; i < 5; i++ {
		m.tick()
	}
	if m.Engaged() {
		t.Fatal("a single spike must not engage")
	}
}

func TestModeOffNeverEngages(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	writePolicy(t, dir, &Params{
		Mode:                "off",
		CapacityBytesPerSec: 1_000_000,
		Users:               map[string]int64{"a": 0},
	})
	m.loadPolicy()
	feed(m, "a", DirDown, 10_000_000)
	for i := 0; i < 10; i++ {
		m.tick()
	}
	if m.Engaged() {
		t.Fatal("mode off must never engage")
	}
	if m.Snapshot()["a"].Cap != 0 {
		t.Fatal("mode off must never cap")
	}
}

// ---------------------------------------------------------------- throttle

func TestThrottlePacesAtCap(t *testing.T) {
	dir := t.TempDir()
	m, clock := newTestManager(dir)
	writePolicy(t, dir, &Params{
		Mode:                "on",
		CapacityBytesPerSec: 100_000,
		Users:               map[string]int64{"a": 1},
	})
	m.loadPolicy()
	setDemand(m, "a", 0, 200_000)
	if cap := shapeNow(m)["a"]; cap != 100_000 {
		t.Fatalf("cap = %d, want 100000", cap)
	}

	// sleep consumes wall time: advance the fake clock by the slept amount,
	// exactly like the real clock does around time.Sleep
	start := clock.Now()
	var slept time.Duration
	m.sleep = func(d time.Duration) {
		slept += d
		clock.Advance(d)
	}
	c := m.Counter(nil, "a", DirDown)
	for i := 0; i < 16; i++ {
		c.Add(64 << 10)
	}
	elapsed := clock.Now().Sub(start)
	rate := float64(16*64<<10) / elapsed.Seconds()
	if rate < 90_000 || rate > 110_000 {
		t.Fatalf("effective rate %.0f B/s, want ≈100000", rate)
	}
	if slept == 0 {
		t.Fatal("capped user must be paced")
	}
}

func TestThrottleIdlePathFree(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	writePolicy(t, dir, &Params{
		Mode:                "on",
		CapacityBytesPerSec: 100_000,
		Users:               map[string]int64{"a": 1, "b": 1},
	})
	m.loadPolicy()
	setDemand(m, "a", 0, 200_000)
	shapeNow(m)

	if m.Snapshot()["b"].Cap != 0 {
		t.Fatal("idle user must have no cap")
	}
	slept := time.Duration(0)
	m.sleep = func(d time.Duration) { slept += d }
	m.Counter(nil, "b", DirDown).Add(1 << 20)
	if slept != 0 {
		t.Fatalf("idle user must not be paced, slept %v", slept)
	}
}

func TestThrottleShareAcrossLinks(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	writePolicy(t, dir, &Params{
		Mode:                "on",
		CapacityBytesPerSec: 100_000,
		Users:               map[string]int64{"a": 1},
	})
	m.loadPolicy()
	setDemand(m, "a", 0, 200_000)
	if cap := shapeNow(m)["a"]; cap != 100_000 {
		t.Fatalf("cap = %d, want 100000", cap)
	}

	var waits []time.Duration
	m.sleep = func(d time.Duration) { waits = append(waits, d) }
	// two links active simultaneously: each gets half the cap (50000 B/s)
	c1 := m.Counter(nil, "a", DirDown)
	c2 := m.Counter(nil, "a", DirDown)
	// link 1 alone: share 100000, burst credit absorbs part of the 1 s cost
	// → waits ≈0.345 s (link schedule, bucket still positive… barely)
	c1.Add(100_000)
	// link 2 joins: 200 KB total sent at a 100 KB/s cap → the user-level
	// bucket is 134 KB in debt → waits ≈1.34 s regardless of the link split
	c2.Add(100_000)
	if len(waits) != 2 {
		t.Fatalf("waits = %v, want two paced adds", waits)
	}
	if waits[0] < 250*time.Millisecond || waits[0] > 450*time.Millisecond {
		t.Fatalf("wait[0] %v, want ≈0.345s", waits[0])
	}
	if waits[1] < 1200*time.Millisecond || waits[1] > 1500*time.Millisecond {
		t.Fatalf("wait[1] %v, want ≈1.34s (user-level bucket debt)", waits[1])
	}
}

func TestThrottleCombinedDirections(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	writePolicy(t, dir, &Params{
		Mode:                "on",
		CapacityBytesPerSec: 100_000,
		Users:               map[string]int64{"a": 1},
	})
	m.loadPolicy()
	// demand in BOTH directions: the cap limits the combined rate
	setDemand(m, "a", 100_000, 100_000)
	s := m.Snapshot()["a"]
	shapeNow(m)
	s = m.Snapshot()["a"]
	if s.DemandUp != 100_000 || s.DemandDown != 100_000 {
		t.Fatalf("demand up/down = %d/%d, want 100000/100000", s.DemandUp, s.DemandDown)
	}
	if s.Cap != 100_000 {
		t.Fatalf("cap = %d, want 100000 (single user, combined limit)", s.Cap)
	}
	// two links in opposite directions share the cap: 50k each
	var total time.Duration
	m.sleep = func(d time.Duration) { total += d }
	up := m.Counter(nil, "a", DirUp)
	down := m.Counter(nil, "a", DirDown)
	up.Add(50_000)
	down.Add(50_000)
	// combined 100k bytes at cap 100000/s: ≈1 s of schedule consumed in total
	if total > 1500*time.Millisecond {
		t.Fatalf("total wait %v, want ≈1s", total)
	}
}

// ---------------------------------------------------------------- deny new

func TestDenyNew(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	writePolicy(t, dir, &Params{
		Mode:                "auto",
		CapacityBytesPerSec: 1_000_000,
		DenyNewBelowWeight:  5,
		EngagePct:           10,
		EngageSeconds:       1,
		Users:               map[string]int64{"max": 16, "start": 1},
		ExemptUsers:         []string{"admin"},
	})
	m.loadPolicy()

	if m.DenyNew("start") {
		t.Fatal("idle node must never deny")
	}
	feed(m, "max", DirDown, 2_000_000)
	m.tick() // demand 400k ≥ 100k threshold, 1 sustained second → engage
	if !m.Engaged() {
		t.Fatal("must engage")
	}
	if !m.DenyNew("start") {
		t.Fatal("start (weight 1 < 5) must be denied")
	}
	if m.DenyNew("max") {
		t.Fatal("max (weight 16) must pass")
	}
	if m.DenyNew("admin") {
		t.Fatal("exempt must pass")
	}
	if !m.DenyNew("ghost") {
		t.Fatal("unknown user (default weight 0 < 5) must be denied")
	}
}

// ---------------------------------------------------------------- metering

func TestDemandEWMA(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	writePolicy(t, dir, &Params{Mode: "on", CapacityBytesPerSec: 1_000_000})
	m.loadPolicy()

	feed(m, "a", DirDown, 500_000)
	m.tick()
	// alpha = 1/5: demand = 0 + 0.2*500000 = 100000
	if d := m.Snapshot()["a"].DemandDown; d != 100_000 {
		t.Fatalf("demand = %d, want 100000 after one tick", d)
	}
	feed(m, "a", DirDown, 500_000)
	m.tick()
	// 100000 + 0.2*(500000-100000) = 180000
	if d := m.Snapshot()["a"].DemandDown; d != 180_000 {
		t.Fatalf("demand = %d, want 180000 after two ticks", d)
	}
}

func TestMeteringWithoutPolicy(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	feed(m, "a", DirUp, 1000)
	feed(m, "a", DirDown, 2000)
	m.tick()
	// no policy: window defaults to 5, alpha = 0.2
	s := m.Snapshot()["a"]
	if s.DemandUp != 200 || s.DemandDown != 400 {
		t.Fatalf("demand = %+v, want 200/400 (alpha 0.2)", s)
	}
}

// ---------------------------------------------------------------- counter chain

func TestCounterChainsThroughBase(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	base := &memCounter{}
	c := m.Counter(base, "a", DirDown)
	c.Add(1234)
	if base.n != 1234 {
		t.Fatalf("base got %d, want 1234", base.n)
	}
	if c.Value() != 1234 {
		t.Fatalf("value = %d, want 1234", c.Value())
	}
	c.Set(50)
	if base.n != 50 {
		t.Fatalf("base after Set = %d, want 50", base.n)
	}
}

type memCounter struct{ n int64 }

func (c *memCounter) Value() int64     { return c.n }
func (c *memCounter) Set(v int64) int64 { old := c.n; c.n = v; return old }
func (c *memCounter) Add(v int64) int64 { c.n += v; return c.n }

// ---------------------------------------------------------------- concurrency

func TestConcurrentAddsAndPolicy(t *testing.T) {
	dir := t.TempDir()
	m, _ := newTestManager(dir)
	pol := func() *Params {
		return &Params{
			Mode:                "on",
			CapacityBytesPerSec: 50_000_000,
			Users:               map[string]int64{"a": 1, "b": 6, "c": 16},
		}
	}
	writePolicy(t, dir, pol())
	m.loadPolicy()
	m.sleep = func(d time.Duration) {}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				writePolicy(t, dir, pol())
				m.loadPolicy()
				m.tick()
			}
		}
	}()
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			email := []string{"a", "b", "c", "admin"}[i]
			c := m.Counter(nil, email, i%2)
			for j := 0; j < 3000; j++ {
				c.Add(1500)
			}
		}(i)
	}
	time.Sleep(200 * time.Millisecond)
	close(stop)
	wg.Wait()
	m.Close()
}

// ---------------------------------------------------------------- misc

func TestSharedPolicyFileRoundtrip(t *testing.T) {
	// policy.json carrying both wlquota fields and prio must decode cleanly
	dir := t.TempDir()
	raw := `{"v":1,"throttle_bytes_per_sec":8000,"boot":"x","acked_seq":3,` +
		`"users":{"100":123},` +
		`"prio":{"mode":"auto","capacity_bytes_per_sec":500000,` +
		`"users":{"100":16},"exempt_users":["1"]}}`
	if err := os.WriteFile(filepath.Join(dir, PolicyName), []byte(raw), 0o644); err != nil {
		t.Fatal(err)
	}
	m, _ := newTestManager(dir)
	m.loadPolicy()
	p := m.params.Load()
	if p == nil || p.capacity != 500_000 {
		t.Fatalf("prio not parsed: %+v", p)
	}
	if m.Snapshot()["100"].Weight != 16 {
		t.Fatal("weight not applied")
	}
	if m.Snapshot()["1"].Weight != -1 || !m.Snapshot()["1"].Exempt {
		t.Fatal("exempt not applied")
	}
}

func TestHumanBytes(t *testing.T) {
	cases := map[int64]string{
		500:        "500 B",
		90 * 1024:  "90.0 KiB",
		1048576:    "1.0 MiB",
		87_381_326: "83.3 MiB",
	}
	for in, want := range cases {
		if got := humanBytes(in); got != want {
			t.Fatalf("humanBytes(%d) = %q, want %q", in, got, want)
		}
	}
}

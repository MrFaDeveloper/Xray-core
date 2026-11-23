package wlquota

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/stats"
)

func newTest(t *testing.T) *Manager {
	t.Helper()
	m, err := New(t.TempDir(), `_CDN_XHTTP$`)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func journalSum(t *testing.T, m *Manager) map[string][2]int64 {
	t.Helper()
	es, err := ReadJournal(filepath.Join(m.dir, JournalName))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	out := map[string][2]int64{}
	seen := map[uint64]bool{}
	for _, e := range es {
		if e.Boot != m.boot {
			t.Fatalf("foreign boot %q", e.Boot)
		}
		if seen[e.Seq] {
			t.Fatalf("duplicate seq %d", e.Seq)
		}
		seen[e.Seq] = true
		for k, v := range e.Users {
			s := out[k]
			s[0] += v[0]
			s[1] += v[1]
			out[k] = s
		}
	}
	return out
}

func TestIsWL(t *testing.T) {
	m := newTest(t)
	for tag, want := range map[string]bool{
		"NL_CDN_XHTTP": true, "DE_CDN_XHTTP": true, "NL_XHTTP": false, "": false, "NL_CDN_XHTTP_OLD": false,
	} {
		if got := m.IsWL(tag); got != want {
			t.Errorf("IsWL(%q)=%v", tag, got)
		}
	}
	var nilM *Manager
	if nilM.IsWL("NL_CDN_XHTTP") {
		t.Error("nil manager must be off")
	}
}

// Every byte added concurrently while flushes run must appear in the journal
// exactly once, and the stock counter must see exactly the same bytes.
func TestConcurrentAddFlushExact(t *testing.T) {
	m := newTest(t)
	base := new(stats.Counter)
	const workers, adds = 16, 5000
	var want atomic.Int64
	var wg sync.WaitGroup
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
				if err := m.Flush(); err != nil {
					t.Error(err)
				}
			}
		}
	}()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			c := m.Counter(base, "7", DirDown)
			for i := 0; i < adds; i++ {
				n := int64(1 + (i*31+w)%9000)
				c.Add(n)
				want.Add(n)
			}
		}(w)
	}
	wg.Wait()
	close(stop)
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	got := journalSum(t, m)["7"]
	if got[DirDown] != want.Load() || got[DirUp] != 0 {
		t.Fatalf("journal %v, want down=%d", got, want.Load())
	}
	if base.Value() != want.Load() {
		t.Fatalf("stock counter %d, want %d", base.Value(), want.Load())
	}
}

func TestNilBaseCounter(t *testing.T) {
	m := newTest(t)
	c := m.Counter(nil, "u", DirUp)
	c.Add(10)
	c.Add(0)
	c.Add(-5) // ignored for WL
	if v := c.Value(); v != 10 {
		t.Fatalf("value %d", v)
	}
	if err := m.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := journalSum(t, m)["u"]; got != [2]int64{10, 0} {
		t.Fatalf("got %v", got)
	}
}

func TestFlushFailureKeepsBytes(t *testing.T) {
	m := newTest(t)
	c := m.Counter(nil, "u", DirUp)
	c.Add(1000)
	// Make the journal path a directory so the append fails.
	jp := filepath.Join(m.dir, JournalName)
	if err := os.Mkdir(jp, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := m.Flush(); err == nil {
		t.Fatal("flush must fail")
	}
	if got := m.Snapshot()["u"]; got[DirUp] != 1000 {
		t.Fatalf("bytes lost on failed flush: %v", got)
	}
	os.Remove(jp)
	c.Add(24)
	if err := m.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := journalSum(t, m)["u"]; got[DirUp] != 1024 {
		t.Fatalf("got %v", got)
	}
	es, _ := ReadJournal(jp)
	if len(es) != 1 || es[0].Seq != 1 {
		t.Fatalf("a failed flush must not consume a seq: %+v", es)
	}
}

func TestEmptyFlushWritesNothing(t *testing.T) {
	m := newTest(t)
	if err := m.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(m.dir, JournalName)); !os.IsNotExist(err) {
		t.Fatal("journal must not be created without bytes")
	}
}

// Bytes the collector has not acknowledged yet are subtracted from the lease
// locally; acknowledged ones are not subtracted twice.
func TestRemainingAccountsUnacked(t *testing.T) {
	m := newTest(t)
	c := m.Counter(nil, "u", DirDown)
	c.Add(300)
	m.Flush() // seq 1: 300
	c.Add(200)
	m.Flush() // seq 2: 200
	c.Add(50) // pending

	m.ApplyPolicy(&Policy{Boot: m.boot, AckedSeq: 1, Users: map[string]int64{"u": 1000}})
	u := m.user("u")
	if r := u.remaining(); r != 1000-200-50 {
		t.Fatalf("remaining %d", r)
	}
	// Policy from a previous process: nothing of this boot is acknowledged.
	m.ApplyPolicy(&Policy{Boot: "old", AckedSeq: 99, Users: map[string]int64{"u": 1000}})
	if r := u.remaining(); r != 1000-200-50 {
		t.Fatalf("remaining after foreign boot %d", r)
	}
	m.ApplyPolicy(&Policy{Boot: m.boot, AckedSeq: 2, Users: map[string]int64{"u": 1000}})
	if r := u.remaining(); r != 950 {
		t.Fatalf("remaining after ack %d", r)
	}
	m.Flush()
	if r := u.remaining(); r != 950 {
		t.Fatalf("flush must not change remaining: %d", r)
	}
}

type fakeClock struct {
	mu    sync.Mutex
	t     time.Time
	slept time.Duration
}

func (f *fakeClock) now() time.Time { f.mu.Lock(); defer f.mu.Unlock(); return f.t }
func (f *fakeClock) sleep(d time.Duration) {
	f.mu.Lock()
	f.t = f.t.Add(d)
	f.slept += d
	f.mu.Unlock()
}

func throttledManager(t *testing.T, rate int64, users map[string]int64) (*Manager, *fakeClock) {
	m := newTest(t)
	fc := &fakeClock{t: time.Unix(1_800_000_000, 0)}
	m.now, m.sleep = fc.now, fc.sleep
	m.ApplyPolicy(&Policy{ThrottleBytesPerSec: rate, Boot: m.boot, Users: users})
	return m, fc
}

func TestThrottleRate(t *testing.T) {
	const rate = 8000
	m, fc := throttledManager(t, rate, map[string]int64{"slow": 0, "fast": 1 << 40})
	slow := m.Counter(nil, "slow", DirDown)
	fast := m.Counter(nil, "fast", DirDown)

	fast.Add(10 << 20)
	if fc.slept != 0 {
		t.Fatal("user with allowance must not wait")
	}
	const total = 800_000
	for sent := 0; sent < total; sent += 4000 {
		slow.Add(4000)
	}
	got := fc.slept.Seconds()
	want := float64(total-int(BurstBytes)) / rate
	if got < want*0.98 || got > want*1.02 {
		t.Fatalf("slept %.2fs, want ≈ %.2fs", got, want)
	}
	if !m.Throttled("slow") || m.Throttled("fast") || m.Throttled("nobody") {
		t.Fatal("Throttled() mismatch")
	}
	// Both bytes are still counted exactly.
	m.Flush()
	if s := journalSum(t, m); s["slow"][DirDown] != total || s["fast"][DirDown] != 10<<20 {
		t.Fatalf("journal %v", s)
	}
}

func TestThrottleKicksInWhenAllowanceRunsOut(t *testing.T) {
	m, fc := throttledManager(t, 8000, map[string]int64{"u": 1 << 20})
	c := m.Counter(nil, "u", DirUp)
	c.Add(1 << 20) // exactly the allowance: free
	if fc.slept != 0 {
		t.Fatalf("slept %v before exhausting", fc.slept)
	}
	c.Add(64 << 10)
	if fc.slept == 0 {
		t.Fatal("must wait after the allowance is spent")
	}
}

func TestThrottleShadowAndStalePolicy(t *testing.T) {
	m, fc := throttledManager(t, 0, map[string]int64{"u": 0})
	m.Counter(nil, "u", DirUp).Add(1 << 20)
	if fc.slept != 0 {
		t.Fatal("rate 0 is shadow mode")
	}
	m.rate.Store(8000)
	m.policyLive.Store(false) // stale policy → fail-open
	m.Counter(nil, "u", DirUp).Add(1 << 20)
	if fc.slept != 0 {
		t.Fatal("stale policy must not throttle")
	}
}

// Two live connections share the rate; a small message on a third,
// newly active connection waits only for its own bytes.
func TestThrottleFairShare(t *testing.T) {
	const rate = 9000
	m, fc := throttledManager(t, rate, map[string]int64{"u": 0})
	a := m.Counter(nil, "u", DirDown).(*teeCounter)
	b := m.Counter(nil, "u", DirDown).(*teeCounter)
	a.Add(BurstBytes) // burst used up on both
	b.Add(BurstBytes)
	before := fc.slept
	a.Add(3000) // k=2 → 4500 B/s → 0.667 s
	if d := (fc.slept - before).Seconds(); d < 0.6 || d > 0.7 {
		t.Fatalf("shared wait %.3fs", d)
	}
	msg := m.Counter(nil, "u", DirDown)
	before = fc.slept
	msg.Add(1500) // fits the new connection's burst
	if fc.slept != before {
		t.Fatal("a small message must pass in the burst")
	}
}

func TestPolicyFileReload(t *testing.T) {
	m := newTest(t)
	write := func(p Policy) {
		b, _ := json.Marshal(p)
		tmp := filepath.Join(m.dir, "p.tmp")
		os.WriteFile(tmp, b, 0o644)
		os.Rename(tmp, filepath.Join(m.dir, PolicyName))
	}
	write(Policy{ThrottleBytesPerSec: 8000, Boot: m.boot, Users: map[string]int64{"u": 0}})
	m.loadPolicy()
	if !m.Throttled("u") {
		t.Fatal("policy not applied")
	}
	time.Sleep(10 * time.Millisecond) // distinct mtime
	write(Policy{ThrottleBytesPerSec: 8000, Boot: m.boot, Users: map[string]int64{"u": 5 << 20}})
	future := time.Now().Add(time.Second)
	os.Chtimes(filepath.Join(m.dir, PolicyName), future, future)
	m.loadPolicy()
	if m.Throttled("u") {
		t.Fatal("new lease not applied")
	}
	os.Remove(filepath.Join(m.dir, PolicyName))
	m.loadPolicy()
	if m.policyLive.Load() {
		t.Fatal("missing policy must be fail-open")
	}
}

func TestCloseFlushesAndStops(t *testing.T) {
	m := newTest(t)
	m.Start()
	m.Counter(nil, "u", DirUp).Add(123)
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if got := journalSum(t, m)["u"]; got[DirUp] != 123 {
		t.Fatalf("got %v", got)
	}
	if err := m.Close(); err != nil { // idempotent
		t.Fatal(err)
	}
}

func TestGateHoldsUntilRoutingDecides(t *testing.T) {
	m := newTest(t)
	m.SetFreeRules(" wl-ping, wl-monitor ,wl-wifi-block,")
	if !m.IsFreeRule("wl-ping") || !m.IsFreeRule("wl-monitor") || m.IsFreeRule("wl-mobile") || m.IsFreeRule("") {
		t.Fatal("free rules parsed wrong")
	}
	base := new(stats.Counter)

	charged := m.NewGate("u")
	up := m.GatedCounter(base, "u", DirUp, charged)
	down := m.GatedCounter(base, "u", DirDown, charged)
	up.Add(700) // read by the sniffer before routing
	if got := m.Snapshot()["u"]; got != [2]int64{} {
		t.Fatalf("bytes must wait for routing: %v", got)
	}
	charged.Decide(false)
	down.Add(300)
	charged.Decide(true) // a second decision is ignored
	up.Add(5)

	free := m.NewGate("u")
	fu := m.GatedCounter(base, "u", DirUp, free)
	fd := m.GatedCounter(base, "u", DirDown, free)
	fu.Add(100)
	free.Decide(true)
	fd.Add(4000)
	fu.Add(1)
	free.Decide(false) // ignored

	if got := m.Snapshot()["u"]; got != [2]int64{705, 300} {
		t.Fatalf("WL %v, want [705 300]", got)
	}
	if base.Value() != 700+300+5+100+4000+1 {
		t.Fatalf("stock counter must see every byte, got %d", base.Value())
	}
	var nilGate *Gate
	nilGate.Decide(true) // no-op
}

func TestGateConcurrentDecide(t *testing.T) {
	m := newTest(t)
	g := m.NewGate("u")
	c := m.GatedCounter(nil, "u", DirDown, g)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				c.Add(3)
			}
		}()
	}
	g.Decide(false)
	wg.Wait()
	if got := m.Snapshot()["u"][DirDown]; got != 8*1000*3 {
		t.Fatalf("got %d", got)
	}
}

func TestTFInboundMatch(t *testing.T) {
	m := newTest(t)
	if err := m.SetTFInbounds(`_CDN_XHTTP_TF$`, defaultTFRateBytesPerSec); err != nil {
		t.Fatal(err)
	}
	for tag, want := range map[string]bool{
		"NL_CDN_XHTTP_TF": true, "DE_CDN_XHTTP_TF": true, "NL_CDN_XHTTP": false, "": false,
	} {
		if got := m.IsTF(tag); got != want {
			t.Errorf("IsTF(%q)=%v", tag, got)
		}
	}
	var nilM *Manager
	if nilM.IsTF("NL_CDN_XHTTP_TF") {
		t.Error("nil manager must be off")
	}
	if err := m.SetTFInbounds(`(`, 1); err == nil {
		t.Error("invalid regex must fail")
	}
}

// Free-class bytes must feed the stock counter, must never reach the journal
// and must not touch the allowance, while still being paced at the fixed rate.
func TestTFFreeButCapped(t *testing.T) {
	const rate = 100_000
	m := newTest(t)
	fc := &fakeClock{t: time.Unix(1_800_000_000, 0)}
	m.now, m.sleep = fc.now, fc.sleep
	if err := m.SetTFInbounds(`_CDN_XHTTP_TF$`, rate); err != nil {
		t.Fatal(err)
	}
	// A WL policy with an exhausted allowance must not slow free-class bytes.
	m.ApplyPolicy(&Policy{ThrottleBytesPerSec: 1, Boot: m.boot, Users: map[string]int64{"u": 0}})

	base := new(stats.Counter)
	c := m.TFCounter(base, "u", DirDown)
	const total = 400_000
	for sent := 0; sent < total; sent += 4000 {
		c.Add(4000)
	}
	if base.Value() != total {
		t.Fatalf("stock counter got %d, want %d", base.Value(), total)
	}
	if got := fc.slept.Seconds(); got <= 0 {
		t.Fatal("free class must pace even when no policy is loaded")
	}
	// Pacing is the fixed rate, not the (much slower) quota throttle rate.
	share := float64(total-BurstBytes) / rate
	if got := fc.slept.Seconds(); got < share*0.9 || got > share*1.1 {
		t.Fatalf("slept %.3fs, want ≈ %.3fs", got, share)
	}
	if err := m.Flush(); err != nil {
		t.Fatal(err)
	}
	if s := journalSum(t, m); len(s) != 0 {
		t.Fatalf("free-class bytes reached the journal: %v", s)
	}
	if got := m.Snapshot()["u"]; got != [2]int64{} {
		t.Fatalf("free-class bytes touched the WL allowance: %v", got)
	}
}

// Two live free-class links share the fixed rate; WL links do not dilute it.
func TestTFFairShare(t *testing.T) {
	const rate = 90_000
	m := newTest(t)
	fc := &fakeClock{t: time.Unix(1_800_000_000, 0)}
	m.now, m.sleep = fc.now, fc.sleep
	if err := m.SetTFInbounds(`_CDN_XHTTP_TF$`, rate); err != nil {
		t.Fatal(err)
	}
	a := m.TFCounter(nil, "u", DirDown)
	b := m.TFCounter(nil, "u", DirDown)
	wl := m.Counter(nil, "u", DirDown) // count-only class, never leased → no pacing
	a.Add(BurstBytes)
	b.Add(BurstBytes)
	before := fc.slept
	a.Add(3000) // k=2 → 45_000 B/s → ≈ 0.067 s
	if d := (fc.slept - before).Seconds(); d < 0.05 || d > 0.08 {
		t.Fatalf("shared wait %.3fs, want ≈ 0.067s", d)
	}
	_ = wl
}

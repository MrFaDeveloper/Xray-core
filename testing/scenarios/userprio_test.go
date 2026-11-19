package scenarios

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/userprio"
	"github.com/xtls/xray-core/app/wlquota"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/net"
	core "github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/testing/servers/tcp"
)

type echoServer struct {
	dest net.Destination
	srv  *tcp.Server
}

func startEcho(t *testing.T) *echoServer {
	echo := tcp.Server{MsgProcessor: xor}
	dest, err := echo.Start()
	common.Must(err)
	return &echoServer{dest: dest, srv: &echo}
}

func (e *echoServer) close() { e.srv.Close() }

// echoLoopUntil echoes size-byte payloads back to back for the window and
// returns the total verified bytes. The shaping reacts to demand once a
// second, so a throughput test must stream for a while instead of one shot.
func echoLoopUntil(port net.Port, size int, window time.Duration) int64 {
	start := time.Now()
	var total int64
	for {
		left := window - time.Since(start)
		if left <= 300*time.Millisecond {
			return total
		}
		if err := streamEcho(port, size, left+3*time.Second); err != nil {
			return total
		}
		total += int64(size)
	}
}

// echoLoopMeasured discards a warmup stretch (the shaper needs a tick or two
// to observe demand before capping) and then returns the verified bytes of
// the measured window.
func echoLoopMeasured(port net.Port, size int, warmup, window time.Duration) int64 {
	deadline := time.Now().Add(warmup)
	for time.Now().Before(deadline) {
		// the shaper engages mid-echo, so truncated echoes here are expected
		if streamEcho(port, size, time.Until(deadline)+8*time.Second) != nil {
			break
		}
	}
	return echoLoopUntil(port, size, window)
}

// startPrioRig is startWLRig with a combined policy.json: the wlquota section
// and the userprio `prio` object. When wlStateEnv is true the state directory
// is published through XRAY_WL_STATE_DIR (the production layout both features
// share); otherwise XRAY_PRIO_STATE_DIR is set explicitly.
func startPrioRig(t *testing.T, users []wlUser, routes map[string]struct {
	user int
	wl   bool
}, quota *wlquota.Policy, prio *userprio.Params, wlStateEnv bool) *wlRig {
	t.Helper()
	dir := t.TempDir()
	if wlStateEnv {
		t.Setenv("XRAY_WL_STATE_DIR", dir)
	} else {
		t.Setenv("XRAY_PRIO_STATE_DIR", dir)
	}
	if quota != nil || prio != nil {
		raw := map[string]any{}
		if quota != nil {
			b, err := json.Marshal(quota)
			common.Must(err)
			common.Must(json.Unmarshal(b, &raw))
		}
		if prio != nil {
			b, err := json.Marshal(map[string]any{"prio": prio})
			common.Must(err)
			common.Must(json.Unmarshal(b, &raw))
		}
		b, err := json.Marshal(raw)
		common.Must(err)
		common.Must(os.WriteFile(filepath.Join(dir, wlquota.PolicyName), b, 0o644))
	}

	echo := startEcho(t)

	wlPort, plainPort, cmdPort := tcp.PickPort(), tcp.PickPort(), tcp.PickPort()
	configs := []*core.Config{wlServerConfig(wlPort, plainPort, cmdPort, users)}
	ports := map[string]net.Port{}
	for name, r := range routes {
		lp := tcp.PickPort()
		ports[name] = lp
		sp, path := plainPort, "/plain/"
		if r.wl {
			sp, path = wlPort, "/quota-test/"
		}
		configs = append(configs, wlClientConfig(lp, sp, path, echo.dest, users[r.user]))
	}
	procs, err := InitializeServerConfigs(configs...)
	if err != nil {
		echo.close()
		t.Fatal(err)
	}
	rig := &wlRig{dir: dir, server: procs[0], cmdPort: cmdPort, ports: ports}
	rig.closeFn = func() {
		for _, p := range procs[1:] {
			CloseServer(p)
		}
		if rig.server.ProcessState == nil {
			CloseServer(rig.server)
		}
		echo.close()
	}
	t.Cleanup(rig.closeFn)
	return rig
}

// TestUserPrioFloorThrottlesLowestWeight: with the shaping always on, a
// zero-weight user (trial) crawls at the policy floor while a max-weight user
// downloads at full local speed, and every byte stays accounted.
func TestUserPrioFloorThrottlesLowestWeight(t *testing.T) {
	users := []wlUser{{"1", newUUID()}, {"2", newUUID()}}
	rig := startPrioRig(t, users, map[string]struct {
		user int
		wl   bool
	}{
		"u1fast": {0, false},
		"u2slow": {1, false},
	}, &wlquota.Policy{Version: 1, ThrottleBytesPerSec: 0, Users: map[string]int64{"1": 1 << 40, "2": 1 << 40}},
		&userprio.Params{
			Mode:                "on",
			CapacityBytesPerSec: 4 << 20,
			FloorBytesPerSec:    16 << 10,
			Users:               map[string]int64{"1": 16, "2": 0},
		}, true)

	const loopSize = 32 << 10
	const warmup = 4 * time.Second
	const window = 10 * time.Second
	totals := map[string]int64{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	run := func(name string, size int, wu time.Duration) {
		defer wg.Done()
		got := echoLoopMeasured(rig.ports[name], size, wu, window)
		mu.Lock()
		totals[name] = got
		mu.Unlock()
	}
	wg.Add(2)
	go run("u1fast", 4<<20, 0)
	go run("u2slow", loopSize, warmup)
	wg.Wait()

	hi, lo := totals["u1fast"], totals["u2slow"]
	t.Logf("10 s totals (after %v warmup): u1 (weight 16) = %d B, u2 (weight 0, floor 16 KiB/s) = %d B", warmup, hi, lo)
	// u2 must crawl near the floor: the 64 KiB burst goes through at once,
	// the rest is paced at 16 KiB/s → roughly 6 echoes in 10 s.
	if lo < 64<<10 {
		t.Errorf("zero-weight user got %d B — connection cut instead of floored", lo)
	}
	if lo > 384<<10 {
		t.Errorf("zero-weight user got %d B in %v — floor did not engage", lo, window)
	}
	// u1 rides at its share (the whole 4 MiB/s capacity) — far ahead of u2.
	if hi < 10*lo {
		t.Errorf("heavy-weight user got %d B vs zero-weight %d B — priority inverted", hi, lo)
	}

	// every byte stays accounted through the priority counter chain
	sc, closeConn := rig.stats(t)
	if up := userCounter(t, sc, "1", "uplink"); up < hi {
		t.Errorf("user 1 uplink %d < verified echo bytes %d (counting must stay exact)", up, hi)
	}
	if up := userCounter(t, sc, "2", "uplink"); up < lo {
		t.Errorf("user 2 uplink %d < verified echo bytes %d", up, lo)
	}
	closeConn()
	CloseServer(rig.server)
}

// TestUserPrioDenyNewConnections: under sustained congestion new connections
// of users below the deny threshold are refused, while heavy-weight users
// keep connecting.
func TestUserPrioDenyNewConnections(t *testing.T) {
	users := []wlUser{{"1", newUUID()}, {"2", newUUID()}}
	rig := startPrioRig(t, users, map[string]struct {
		user int
		wl   bool
	}{
		"load": {0, false},
		"u1":   {0, false},
		"u2":   {1, false},
	}, nil,
		&userprio.Params{
			Mode:                "auto",
			CapacityBytesPerSec: 1 << 20,
			EngagePct:           10,
			EngageSeconds:       1,
			DenyNewBelowWeight:  5,
			Users:               map[string]int64{"1": 16, "2": 1},
		}, true)

	// sustained load from the heavy user: repeated echoes keep demand far
	// above the engage threshold for the whole test (the load itself is
	// capped at the node capacity, so 15 echoes ≈ 60 s of potential load;
	// the test uses ~10 s and waits at most one in-flight echo on exit)
	stopLoad := make(chan struct{})
	var loadWG sync.WaitGroup
	loadWG.Add(1)
	go func() {
		defer loadWG.Done()
		for i := 0; i < 15; i++ {
			select {
			case <-stopLoad:
				return
			default:
			}
			if err := streamEcho(rig.ports["load"], 4<<20, 30*time.Second); err != nil {
				return
			}
		}
	}()
	defer func() {
		close(stopLoad)
		loadWG.Wait()
	}()

	// let the congestion engage (EWMA needs a few ticks to climb)
	time.Sleep(6 * time.Second)

	// a new connection of the low-weight user must be refused
	if err := streamEcho(rig.ports["u2"], 1<<20, 20*time.Second); err == nil {
		t.Error("low-weight user's new connection was accepted under load")
	} else {
		t.Logf("low-weight user refused as expected: %v", err)
	}
	// the heavy user must still be able to connect
	if err := streamEcho(rig.ports["u1"], 1<<20, 20*time.Second); err != nil {
		t.Errorf("heavy-weight user's new connection failed: %v", err)
	}
}

// TestUserPrioCoexistsWithQuota: the WL quota throttle and the priority floor
// squeeze the same user together, each keeps its own rate, and the WL journal
// stays byte-exact through the combined counter chain.
func TestUserPrioCoexistsWithQuota(t *testing.T) {
	users := []wlUser{{"1", newUUID()}, {"2", newUUID()}}
	const quotaRate = 8000
	rig := startPrioRig(t, users, map[string]struct {
		user int
		wl   bool
	}{
		"u1wl": {0, true},
		"u2wl": {1, true},
	}, &wlquota.Policy{
		Version:             1,
		ThrottleBytesPerSec: quotaRate,
		Users:               map[string]int64{"1": 0, "2": 1 << 40},
	}, &userprio.Params{
		Mode:                "on",
		CapacityBytesPerSec: 1 << 20,
		FloorBytesPerSec:    32 << 10,
		Users:               map[string]int64{"1": 16, "2": 0},
	}, true)

	const quotaSize = 64 << 10 // user 1: exhausted quota → 8 KiB/s → several seconds
	const loopSize = 32 << 10  // user 2: weight 0 → floor 32 KiB/s after engagement
	durations := map[string]time.Duration{}
	totals := map[string]int64{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	run := func(name string, size int) {
		defer wg.Done()
		start := time.Now()
		if err := streamEcho(rig.ports[name], size, 120*time.Second); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		mu.Lock()
		durations[name] = time.Since(start)
		mu.Unlock()
	}
	wg.Add(2)
	go run("u1wl", quotaSize)
	go func() {
		defer wg.Done()
		got := echoLoopMeasured(rig.ports["u2wl"], loopSize, 4*time.Second, 10*time.Second)
		mu.Lock()
		totals["u2wl"] = got
		mu.Unlock()
	}()
	wg.Wait()

	t.Logf("quota-throttled echo = %v, floor-throttled 10 s total = %d B", durations["u1wl"], totals["u2wl"])
	if d := durations["u1wl"]; d < 4*time.Second {
		t.Errorf("quota-exhausted user finished in %v — WL throttle did not hold", d)
	}
	if d := totals["u2wl"]; d < 64<<10 {
		t.Errorf("zero-weight user got %d B — connection cut instead of floored", d)
	} else if d > 640<<10 {
		t.Errorf("zero-weight user got %d B — priority floor did not engage", d)
	}

	// The journal covers every delivered byte (warmup included). Exactness of
	// the combined counter chain: the WL journal of user 1 must equal its
	// single completed echo to the byte, and user 2's stock counter must
	// equal the journal — nothing dropped or duplicated.
	sc, closeConn := rig.stats(t)
	u2up := userCounter(t, sc, "2", "uplink")
	u1up := userCounter(t, sc, "1", "uplink")
	closeConn()
	CloseServer(rig.server)
	got := wlJournalSum(t, rig.dir)
	if got["1"] != [2]int64{quotaSize, quotaSize} {
		t.Errorf("user 1 journal %v, want %d each way (uplink counter %d)", got["1"], quotaSize, u1up)
	}
	if u2up != got["2"][0] {
		t.Errorf("user 2 stock counter %d ≠ journal %d — counting drifted", u2up, got["2"][0])
	}
	if got["2"][0] < u2up {
		t.Errorf("user 2 journal %d < counter %d", got["2"][0], u2up)
	}
}

// TestUserPrioPassiveWithoutPolicy: no `prio` section in policy.json — the
// feature meters but never throttles, traffic flows at full speed.
func TestUserPrioPassiveWithoutPolicy(t *testing.T) {
	users := []wlUser{{"1", newUUID()}, {"2", newUUID()}}
	rig := startPrioRig(t, users, map[string]struct {
		user int
		wl   bool
	}{
		"u1": {0, false},
		"u2": {1, false},
	}, &wlquota.Policy{Version: 1, ThrottleBytesPerSec: 0, Users: map[string]int64{}}, nil, true)

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, name := range []string{"u1", "u2"} {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			if err := streamEcho(rig.ports[name], 4<<20, 30*time.Second); err != nil {
				errs <- fmt.Errorf("%s: %w", name, err)
			}
		}(name)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	_ = time.Second
}

// TestUserPrioOwnStateDir: XRAY_PRIO_STATE_DIR alone (quota off) still shapes.
func TestUserPrioOwnStateDir(t *testing.T) {
	users := []wlUser{{"1", newUUID()}, {"2", newUUID()}}
	rig := startPrioRig(t, users, map[string]struct {
		user int
		wl   bool
	}{
		"u1fast": {0, false},
		"u2slow": {1, false},
	}, nil,
		&userprio.Params{
			Mode:                "on",
			CapacityBytesPerSec: 4 << 20,
			FloorBytesPerSec:    16 << 10,
			Users:               map[string]int64{"1": 16, "2": 0},
		}, false)

	durations := map[string]time.Duration{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	run := func(name string, size int) {
		defer wg.Done()
		start := time.Now()
		got := echoLoopMeasured(rig.ports[name], size, 4*time.Second, 8*time.Second)
		mu.Lock()
		durations[name] = time.Duration(got)
		_ = start
		mu.Unlock()
	}
	wg.Add(2)
	go run("u1fast", 8<<20)
	go run("u2slow", 32<<10)
	wg.Wait()

	lo := durations["u2slow"]
	hi := durations["u1fast"]
	t.Logf("8 s totals via own state dir: u1 = %d B, u2 = %d B", hi, lo)
	if lo < 0 {
		t.Fatal("zero-weight user's echo failed")
	}
	if lo < 64<<10 {
		t.Errorf("zero-weight user got %d B — connection cut instead of floored", lo)
	}
	if lo > 320<<10 {
		t.Errorf("zero-weight user got %d B — floor did not engage via own state dir", lo)
	}
	if hi < 10*lo {
		t.Errorf("priority inverted: u1 %d B vs u2 %d B", hi, lo)
	}
}

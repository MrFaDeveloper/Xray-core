package scenarios

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/commander"
	"github.com/xtls/xray-core/app/policy"
	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/app/router"
	"github.com/xtls/xray-core/app/stats"
	statscmd "github.com/xtls/xray-core/app/stats/command"
	"github.com/xtls/xray-core/app/wlquota"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/uuid"
	core "github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/proxy/dokodemo"
	"github.com/xtls/xray-core/proxy/freedom"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/proxy/vless/inbound"
	"github.com/xtls/xray-core/proxy/vless/outbound"
	"github.com/xtls/xray-core/testing/servers/tcp"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/splithttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// wlUser is one VLESS user of the WL test server.
type wlUser struct {
	email string
	id    string
}

func xhttpStream(path string) *internet.StreamConfig {
	return &internet.StreamConfig{
		ProtocolName: "splithttp",
		TransportSettings: []*internet.TransportConfig{{
			ProtocolName: "splithttp",
			Settings:     serial.ToTypedMessage(&splithttp.Config{Path: path, Mode: "auto"}),
		}},
	}
}

func wlServerConfig(wlPort, plainPort, cmdPort net.Port, users []wlUser) *core.Config {
	var accounts []*protocol.User
	for _, u := range users {
		accounts = append(accounts, &protocol.User{
			Level:   1,
			Email:   u.email,
			Account: serial.ToTypedMessage(&vless.Account{Id: u.id}),
		})
	}
	vlessIn := func(tag string, port net.Port, path string) *core.InboundHandlerConfig {
		return &core.InboundHandlerConfig{
			Tag: tag,
			ReceiverSettings: serial.ToTypedMessage(&proxyman.ReceiverConfig{
				PortList:       &net.PortList{Range: []*net.PortRange{net.SinglePortRange(port)}},
				Listen:         net.NewIPOrDomain(net.LocalHostIP),
				StreamSettings: xhttpStream(path),
			}),
			ProxySettings: serial.ToTypedMessage(&inbound.Config{Users: accounts}),
		}
	}
	return &core.Config{
		App: []*serial.TypedMessage{
			serial.ToTypedMessage(&stats.Config{}),
			serial.ToTypedMessage(&commander.Config{
				Tag:     "api",
				Service: []*serial.TypedMessage{serial.ToTypedMessage(&statscmd.Config{})},
			}),
			serial.ToTypedMessage(&router.Config{
				Rule: []*router.RoutingRule{{
					InboundTag: []string{"api"},
					TargetTag:  &router.RoutingRule_Tag{Tag: "api"},
				}},
			}),
			serial.ToTypedMessage(&policy.Config{
				Level: map[uint32]*policy.Policy{
					1: {Stats: &policy.Policy_Stats{UserUplink: true, UserDownlink: true}},
				},
			}),
		},
		Inbound: []*core.InboundHandlerConfig{
			vlessIn("NL_CDN_XHTTP", wlPort, "/quota-test/"),
			vlessIn("NL_XHTTP", plainPort, "/plain/"),
			{
				Tag: "api",
				ReceiverSettings: serial.ToTypedMessage(&proxyman.ReceiverConfig{
					PortList: &net.PortList{Range: []*net.PortRange{net.SinglePortRange(cmdPort)}},
					Listen:   net.NewIPOrDomain(net.LocalHostIP),
				}),
				ProxySettings: serial.ToTypedMessage(&dokodemo.Config{
					RewriteAddress:  net.NewIPOrDomain(net.LocalHostIP),
					RewritePort:     uint32(cmdPort),
					AllowedNetworks: []net.Network{net.Network_TCP},
				}),
			},
		},
		Outbound: []*core.OutboundHandlerConfig{{
			ProxySettings: serial.ToTypedMessage(&freedom.Config{
				FinalRules: []*freedom.FinalRuleConfig{{Action: freedom.RuleAction_Allow}},
			}),
		}},
	}
}

func wlClientConfig(localPort, serverPort net.Port, path string, dest net.Destination, u wlUser) *core.Config {
	return &core.Config{
		Inbound: []*core.InboundHandlerConfig{{
			ReceiverSettings: serial.ToTypedMessage(&proxyman.ReceiverConfig{
				PortList: &net.PortList{Range: []*net.PortRange{net.SinglePortRange(localPort)}},
				Listen:   net.NewIPOrDomain(net.LocalHostIP),
			}),
			ProxySettings: serial.ToTypedMessage(&dokodemo.Config{
				RewriteAddress:  net.NewIPOrDomain(dest.Address),
				RewritePort:     uint32(dest.Port),
				AllowedNetworks: []net.Network{net.Network_TCP},
			}),
		}},
		Outbound: []*core.OutboundHandlerConfig{{
			ProxySettings: serial.ToTypedMessage(&outbound.Config{
				Vnext: &protocol.ServerEndpoint{
					Address: net.NewIPOrDomain(net.LocalHostIP),
					Port:    uint32(serverPort),
					User:    &protocol.User{Account: serial.ToTypedMessage(&vless.Account{Id: u.id})},
				},
			}),
			SenderSettings: serial.ToTypedMessage(&proxyman.SenderConfig{StreamSettings: xhttpStream(path)}),
		}},
	}
}

// streamEcho sends size random bytes through port and reads the xor-echo back
// concurrently, verifying every byte.
func streamEcho(port net.Port, size int, timeout time.Duration) error {
	conn, err := net.DialTCP("tcp", nil, &net.TCPAddr{IP: []byte{127, 0, 0, 1}, Port: int(port)})
	if err != nil {
		return err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(timeout))
	payload := make([]byte, size)
	common.Must2(rand.Read(payload))
	werr := make(chan error, 1)
	go func() {
		_, err := conn.Write(payload)
		werr <- err
	}()
	got := make([]byte, size)
	if _, err := io.ReadFull(conn, got); err != nil {
		return fmt.Errorf("read %d bytes: %w", size, err)
	}
	if err := <-werr; err != nil {
		return err
	}
	if !bytes.Equal(got, xor(payload)) {
		return fmt.Errorf("payload mismatch")
	}
	return nil
}

func wlJournalSum(t *testing.T, dir string) map[string][2]int64 {
	t.Helper()
	es, err := wlquota.ReadJournal(filepath.Join(dir, wlquota.JournalName))
	if err != nil {
		t.Fatal(err)
	}
	type key struct {
		boot string
		seq  uint64
	}
	seen := map[key]bool{}
	out := map[string][2]int64{}
	for _, e := range es {
		k := key{e.Boot, e.Seq}
		if seen[k] {
			t.Fatalf("duplicate journal entry %v", k)
		}
		seen[k] = true
		for email, b := range e.Users {
			s := out[email]
			s[0] += b[0]
			s[1] += b[1]
			out[email] = s
		}
	}
	return out
}

func userCounter(t *testing.T, c statscmd.StatsServiceClient, email, dir string) int64 {
	t.Helper()
	r, err := c.GetStats(context.Background(), &statscmd.GetStatsRequest{
		Name: "user>>>" + email + ">>>traffic>>>" + dir,
	})
	if err != nil {
		t.Fatal(err)
	}
	return r.Stat.Value
}

type wlRig struct {
	dir     string
	server  *exec.Cmd
	cmdPort net.Port
	ports   map[string]net.Port // client name → local port
	closeFn func()
}

// startWLRig starts one server and a client per entry of routes
// (name → user, wl?).
func startWLRig(t *testing.T, users []wlUser, routes map[string]struct {
	user int
	wl   bool
}, policy *wlquota.Policy) *wlRig {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("XRAY_WL_STATE_DIR", dir)
	if policy != nil {
		b, _ := json.Marshal(policy)
		common.Must(os.WriteFile(filepath.Join(dir, wlquota.PolicyName), b, 0o644))
	}

	echo := tcp.Server{MsgProcessor: xor}
	dest, err := echo.Start()
	common.Must(err)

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
		configs = append(configs, wlClientConfig(lp, sp, path, dest, users[r.user]))
	}
	procs, err := InitializeServerConfigs(configs...)
	if err != nil {
		echo.Close()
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
		echo.Close()
	}
	t.Cleanup(rig.closeFn)
	return rig
}

func (r *wlRig) stats(t *testing.T) (statscmd.StatsServiceClient, func()) {
	conn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", r.cmdPort), grpc.WithTransportCredentials(insecure.NewCredentials()))
	common.Must(err)
	return statscmd.NewStatsServiceClient(conn), func() { conn.Close() }
}

// TestWLQuotaExactOverXHTTP pushes known payloads through a WL and a regular
// XHTTP inbound and checks that the journal holds exactly the WL bytes of each
// user — equal to the stock per-user counter restricted to WL traffic — and
// nothing of the regular inbound.
func TestWLQuotaExactOverXHTTP(t *testing.T) {
	users := []wlUser{{"1", newUUID()}, {"2", newUUID()}}
	rig := startWLRig(t, users, map[string]struct {
		user int
		wl   bool
	}{
		"u1wl":    {0, true},
		"u2wl":    {1, true},
		"u1plain": {0, false},
	}, nil)

	type job struct {
		client string
		size   int
	}
	jobs := []job{
		{"u1wl", 3 << 20}, {"u1wl", 3<<20 + 17}, {"u1wl", 1},
		{"u2wl", 5 << 20}, {"u2wl", 5<<20 - 3},
		{"u1plain", 4 << 20},
	}
	want := map[string]int64{}
	var wg sync.WaitGroup
	errs := make(chan error, len(jobs))
	for _, j := range jobs {
		if j.client != "u1plain" {
			want[j.client] += int64(j.size)
		}
		wg.Add(1)
		go func(j job) {
			defer wg.Done()
			if err := streamEcho(rig.ports[j.client], j.size, 60*time.Second); err != nil {
				errs <- fmt.Errorf("%s: %w", j.client, err)
			}
		}(j)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond) // let the server finish its last writes

	sc, closeConn := rig.stats(t)
	u2up, u2down := userCounter(t, sc, "2", "uplink"), userCounter(t, sc, "2", "downlink")
	u1up := userCounter(t, sc, "1", "uplink")
	closeConn()

	// SIGTERM → server.Close() → wlquota.Shutdown() journals the rest.
	CloseServer(rig.server)

	got := wlJournalSum(t, rig.dir)
	if got["1"] != [2]int64{want["u1wl"], want["u1wl"]} {
		t.Errorf("user 1 WL journal %v, want %d each way (plain traffic must not count)", got["1"], want["u1wl"])
	}
	if got["2"] != [2]int64{want["u2wl"], want["u2wl"]} {
		t.Errorf("user 2 WL journal %v, want %d each way", got["2"], want["u2wl"])
	}
	// User 2 only used WL: the stock counter (what Remnawave bills) must match.
	if u2up != got["2"][0] || u2down != got["2"][1] {
		t.Errorf("stock counter user 2 = %d/%d, WL journal %v", u2up, u2down, got["2"])
	}
	if u1up != want["u1wl"]+4<<20 {
		t.Errorf("stock counter user 1 uplink %d, want WL+plain %d", u1up, want["u1wl"]+4<<20)
	}
}

// TestWLQuotaThrottleOnlyTargetUser: a user without allowance crawls on WL,
// the same user on a regular inbound and another user on WL are untouched,
// and the throttled bytes are still counted exactly.
func TestWLQuotaThrottleOnlyTargetUser(t *testing.T) {
	users := []wlUser{{"1", newUUID()}, {"2", newUUID()}}
	const rate = 8000
	rig := startWLRig(t, users, map[string]struct {
		user int
		wl   bool
	}{
		"u1wl":    {0, true},
		"u1plain": {0, false},
		"u2wl":    {1, true},
	}, &wlquota.Policy{
		Version:             1,
		ThrottleBytesPerSec: rate,
		Users:               map[string]int64{"1": 0, "2": 1 << 40},
	})

	const slowSize = 48 << 10
	const fastSize = 16 << 20
	durations := map[string]time.Duration{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	run := func(name string, size int) {
		defer wg.Done()
		start := time.Now()
		if err := streamEcho(rig.ports[name], size, 90*time.Second); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		mu.Lock()
		durations[name] = time.Since(start)
		mu.Unlock()
	}
	wg.Add(3)
	go run("u1wl", slowSize)
	go run("u2wl", fastSize)
	go run("u1plain", fastSize)
	wg.Wait()

	minSlow := time.Duration(float64(slowSize-wlquota.BurstBytes) / rate * 0.9 * float64(time.Second))
	if durations["u1wl"] < minSlow {
		t.Errorf("throttled user took %v, want ≥ %v", durations["u1wl"], minSlow)
	}
	if durations["u1wl"] > 3*minSlow+5*time.Second {
		t.Errorf("throttled user took %v — slower than the policy rate", durations["u1wl"])
	}
	for _, n := range []string{"u2wl", "u1plain"} {
		if durations[n] > minSlow/2 {
			t.Errorf("%s took %v: an unthrottled flow was slowed down", n, durations[n])
		}
	}
	t.Logf("durations: %v", durations)

	CloseServer(rig.server)
	got := wlJournalSum(t, rig.dir)
	if got["1"] != [2]int64{slowSize, slowSize} || got["2"] != [2]int64{fastSize, fastSize} {
		t.Errorf("journal %v", got)
	}
}

func newUUID() string {
	u := uuid.New()
	return u.String()
}

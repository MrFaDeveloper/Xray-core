package scenarios

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	stdnet "net"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/dns"
	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/common/geodata"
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
	"google.golang.org/protobuf/proto"
)

func TestEgressPolicyVLESS(t *testing.T) {
	geoip, err := proto.Marshal(&geodata.GeoIPList{Entry: []*geodata.GeoIP{{Code: "DIRECT", Cidr: []*geodata.CIDR{{Ip: []byte{127, 0, 0, 0}, Prefix: 8}}}}})
	if err != nil {
		t.Fatal(err)
	}
	geosite, err := proto.Marshal(&geodata.GeoSiteList{Entry: []*geodata.GeoSite{
		{Code: "PROXY", Domain: []*geodata.Domain{{Type: geodata.Domain_Full, Value: "allow.test"}}},
		{Code: "DIRECT", Domain: []*geodata.Domain{{Type: geodata.Domain_Full, Value: "deny.test"}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	info := func(b []byte) map[string]any {
		sum := sha256.Sum256(b)
		return map[string]any{"sha256": hex.EncodeToString(sum[:]), "bytes": len(b)}
	}
	document := map[string]any{
		"schema": "dropconnect.server-policy.v1", "default": "proxy", "order": []string{"block", "proxy", "direct"},
		"geodata":    map[string]any{"geoip": info(geoip), "geosite": info(geosite)},
		"categories": map[string]any{"block": map[string]any{}, "proxy": map[string]any{"geosite": []string{"proxy"}}, "direct": map[string]any{"geoip": []string{"direct"}, "geosite": []string{"direct"}}},
	}
	dir := t.TempDir()
	writeBundle := func(name, hash string, ipData []byte) string {
		t.Helper()
		bundle := filepath.Join(dir, name)
		if err := os.Mkdir(bundle, 0700); err != nil {
			t.Fatal(err)
		}
		document["sourcePolicySha256"] = hash
		policy, err := json.Marshal(document)
		if err != nil {
			t.Fatal(err)
		}
		for name, content := range map[string][]byte{"server-policy.json": policy, "geoip.dat": ipData, "geosite.dat": geosite} {
			if err := os.WriteFile(filepath.Join(bundle, name), content, 0600); err != nil {
				t.Fatal(err)
			}
		}
		return bundle
	}
	original := writeBundle("original", "first", geoip)
	document["categories"].(map[string]any)["block"] = map[string]any{"geosite": []string{"proxy"}}
	updated := writeBundle("updated", "second", geoip)
	corrupt := writeBundle("corrupt", "third", []byte("corrupt geoip"))
	current := filepath.Join(dir, "current")
	statusFile := filepath.Join(dir, "status.json")
	selectBundle := func(bundle string) {
		t.Helper()
		next := filepath.Join(dir, ".current-next")
		if err := os.Symlink(bundle, next); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(next, current); err != nil {
			t.Fatal(err)
		}
	}
	selectBundle(original)
	t.Setenv("XRAY_EGRESS_POLICY_DIR", current)
	t.Setenv("XRAY_EGRESS_STATUS_FILE", statusFile)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	var accepted atomic.Int32
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			go func() { defer conn.Close(); _, _ = io.Copy(conn, conn) }()
		}
	}()
	destPort := uint32(listener.Addr().(*net.TCPAddr).Port)
	udpServer, err := stdnet.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer udpServer.Close()
	var received atomic.Int32
	go func() {
		packet := make([]byte, 1024)
		for {
			n, addr, err := udpServer.ReadFrom(packet)
			if err != nil {
				return
			}
			received.Add(1)
			_, _ = udpServer.WriteTo(packet[:n], addr)
		}
	}()
	udpDestPort := uint32(udpServer.LocalAddr().(*stdnet.UDPAddr).Port)
	userID := protocol.NewID(uuid.New())
	serverPort := tcp.PickPort()
	serverConfig := &core.Config{
		App: []*serial.TypedMessage{serial.ToTypedMessage(&dns.Config{StaticHosts: []*dns.Config_HostMapping{{
			Domain: &geodata.DomainRule{Value: &geodata.DomainRule_Custom{Custom: &geodata.Domain{Type: geodata.Domain_Full, Value: "allow.test"}}},
			Ip:     [][]byte{{127, 0, 0, 1}},
		}}})},
		Inbound: []*core.InboundHandlerConfig{{ReceiverSettings: serial.ToTypedMessage(&proxyman.ReceiverConfig{PortList: &net.PortList{Range: []*net.PortRange{net.SinglePortRange(serverPort)}}, Listen: net.NewIPOrDomain(net.LocalHostIP)}),
			ProxySettings: serial.ToTypedMessage(&inbound.Config{Users: []*protocol.User{{Account: serial.ToTypedMessage(&vless.Account{Id: userID.String()})}}})}},
		Outbound: []*core.OutboundHandlerConfig{{ProxySettings: serial.ToTypedMessage(&freedom.Config{FinalRules: []*freedom.FinalRuleConfig{{Action: freedom.RuleAction_Allow}}})}},
	}
	client := func(host net.Address, port net.Port, network net.Network, targetPort uint32) *core.Config {
		return &core.Config{Inbound: []*core.InboundHandlerConfig{{ReceiverSettings: serial.ToTypedMessage(&proxyman.ReceiverConfig{PortList: &net.PortList{Range: []*net.PortRange{net.SinglePortRange(port)}}, Listen: net.NewIPOrDomain(net.LocalHostIP)}),
			ProxySettings: serial.ToTypedMessage(&dokodemo.Config{RewriteAddress: net.NewIPOrDomain(host), RewritePort: targetPort, AllowedNetworks: []net.Network{network}})}},
			Outbound: []*core.OutboundHandlerConfig{{ProxySettings: serial.ToTypedMessage(&outbound.Config{Vnext: &protocol.ServerEndpoint{Address: net.NewIPOrDomain(net.LocalHostIP), Port: uint32(serverPort), User: &protocol.User{Account: serial.ToTypedMessage(&vless.Account{Id: userID.String()})}}})}}}
	}
	allowPort, denyPort, ipPort := tcp.PickPort(), tcp.PickPort(), tcp.PickPort()
	allowUDP, denyUDP := tcp.PickPort(), tcp.PickPort()
	server, err := InitializeServerConfig(serverConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer CloseAllServers([]*exec.Cmd{server})
	t.Setenv("XRAY_EGRESS_POLICY_DIR", "")
	t.Setenv("XRAY_EGRESS_STATUS_FILE", "")
	servers, err := InitializeServerConfigs(client(net.DomainAddress("allow.test"), allowPort, net.Network_TCP, destPort), client(net.DomainAddress("deny.test"), denyPort, net.Network_TCP, destPort), client(net.LocalHostIP, ipPort, net.Network_TCP, destPort), client(net.DomainAddress("allow.test"), allowUDP, net.Network_UDP, udpDestPort), client(net.LocalHostIP, denyUDP, net.Network_UDP, udpDestPort))
	if err != nil {
		t.Fatal(err)
	}
	defer CloseAllServers(servers)
	exchange := func(conn stdnet.Conn) error {
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		if _, err := conn.Write([]byte("probe")); err != nil {
			return err
		}
		response := make([]byte, 5)
		_, err := io.ReadFull(conn, response)
		if err == nil && string(response) != "probe" {
			t.Errorf("unexpected response %q", response)
		}
		return err
	}
	request := func(port net.Port) error {
		conn, err := stdnet.DialTimeout("tcp", net.TCPDestination(net.LocalHostIP, port).NetAddr(), time.Second)
		if err != nil {
			return err
		}
		defer conn.Close()
		return exchange(conn)
	}
	if err := request(allowPort); err != nil {
		t.Fatalf("proxy exception failed: %v", err)
	}
	before := accepted.Load()
	if err := request(denyPort); err == nil {
		t.Fatal("direct domain was reachable")
	}
	if err := request(ipPort); err == nil {
		t.Fatal("direct IP was reachable")
	}
	if accepted.Load() != before {
		t.Fatal("blocked destination received a connection")
	}
	udpRequest := func(port net.Port) error {
		conn, err := stdnet.DialTimeout("udp", net.UDPDestination(net.LocalHostIP, port).NetAddr(), time.Second)
		if err != nil {
			return err
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		if _, err = conn.Write([]byte("probe")); err != nil {
			return err
		}
		response := make([]byte, 5)
		_, err = io.ReadFull(conn, response)
		return err
	}
	if err := udpRequest(allowUDP); err != nil {
		t.Fatalf("UDP proxy exception failed: %v", err)
	}
	beforeUDP := received.Load()
	if err := udpRequest(denyUDP); err == nil {
		t.Fatal("direct UDP IP was reachable")
	}
	if received.Load() != beforeUDP {
		t.Fatal("blocked UDP destination received a packet")
	}

	type policyStatus struct {
		PID       int    `json:"pid"`
		Instance  string `json:"instanceStartedAt"`
		Bundle    string `json:"policyBundle"`
		Hash      string `json:"policySha256"`
		HotReload bool   `json:"hotReload"`
	}
	waitForBundle := func(bundle, hash string) policyStatus {
		t.Helper()
		var status policyStatus
		deadline := time.Now().Add(25 * time.Second)
		for time.Now().Before(deadline) {
			data, err := os.ReadFile(statusFile)
			if err == nil && json.Unmarshal(data, &status) == nil &&
				status.Bundle == bundle && status.Hash == hash {
				if status.PID != server.Process.Pid || status.Instance == "" || !status.HotReload {
					t.Fatalf("unexpected Xray process status: %+v", status)
				}
				return status
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("Xray did not confirm bundle %q, last status: %+v", bundle, status)
		return status
	}
	first := waitForBundle("original", "first")
	held, err := stdnet.DialTimeout("tcp", net.TCPDestination(net.LocalHostIP, allowPort).NetAddr(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	if err := exchange(held); err != nil {
		t.Fatal(err)
	}
	selectBundle(updated)
	if next := waitForBundle("updated", "second"); next.Instance != first.Instance {
		t.Fatal("Xray instance changed on reload")
	}
	if err := exchange(held); err != nil {
		t.Fatalf("established TCP connection failed after the update: %v", err)
	}
	if err := request(allowPort); err == nil {
		t.Fatal("new TCP connection bypassed the updated policy")
	}
	selectBundle(corrupt)
	time.Sleep(11 * time.Second)
	waitForBundle("updated", "second")
	if err := request(allowPort); err == nil {
		t.Fatal("corrupt bundle disabled the last valid policy")
	}
	selectBundle(original)
	if next := waitForBundle("original", "first"); next.Instance != first.Instance {
		t.Fatal("Xray instance changed on rollback")
	}
	if err := exchange(held); err != nil {
		t.Fatalf("established TCP connection failed after rollback: %v", err)
	}
	if err := request(allowPort); err != nil {
		t.Fatalf("rollback did not restore access: %v", err)
	}
}

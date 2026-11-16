package scenarios

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	stdnet "net"
	"os"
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
	policy, err := json.Marshal(map[string]any{
		"schema": "dropconnect.server-policy.v1", "default": "proxy", "order": []string{"block", "proxy", "direct"},
		"geodata":    map[string]any{"geoip": info(geoip), "geosite": info(geosite)},
		"categories": map[string]any{"block": map[string]any{}, "proxy": map[string]any{"geosite": []string{"proxy"}}, "direct": map[string]any{"geoip": []string{"direct"}, "geosite": []string{"direct"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for name, content := range map[string][]byte{"server-policy.json": policy, "geoip.dat": geoip, "geosite.dat": geosite} {
		if err := os.WriteFile(filepath.Join(dir, name), content, 0600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("XRAY_EGRESS_POLICY_DIR", dir)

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
	servers, err := InitializeServerConfigs(serverConfig, client(net.DomainAddress("allow.test"), allowPort, net.Network_TCP, destPort), client(net.DomainAddress("deny.test"), denyPort, net.Network_TCP, destPort), client(net.LocalHostIP, ipPort, net.Network_TCP, destPort), client(net.DomainAddress("allow.test"), allowUDP, net.Network_UDP, udpDestPort), client(net.LocalHostIP, denyUDP, net.Network_UDP, udpDestPort))
	if err != nil {
		t.Fatal(err)
	}
	defer CloseAllServers(servers)
	request := func(port net.Port) error {
		conn, err := stdnet.DialTimeout("tcp", net.TCPDestination(net.LocalHostIP, port).NetAddr(), time.Second)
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
		if err == nil && string(response) != "probe" {
			t.Errorf("unexpected response %q", response)
		}
		return err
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
}

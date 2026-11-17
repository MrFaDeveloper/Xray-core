package tls

import (
	"crypto/ecdh"
	"crypto/rand"
	gotls "crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/miekg/dns"
	"github.com/xtls/xray-core/common/protocol/tls/cert"
	"golang.org/x/crypto/cryptobyte"
)

func TestECHDial(t *testing.T) {
	// A real ECH handshake and concurrent DNS cache, entirely on loopback.
	// Regional filtering of an unrelated public site must not decide this test.
	const publicName, hiddenName = "public.ech.example", "hidden.ech.example"
	privateKey, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	var builder cryptobyte.Builder
	builder.AddUint16(0xfe0d)
	builder.AddUint16LengthPrefixed(func(b *cryptobyte.Builder) {
		b.AddUint8(7)
		b.AddUint16(0x0020)
		b.AddUint16LengthPrefixed(func(k *cryptobyte.Builder) { k.AddBytes(privateKey.PublicKey().Bytes()) })
		b.AddUint16LengthPrefixed(func(s *cryptobyte.Builder) { s.AddUint16(1); s.AddUint16(1) })
		b.AddUint8(0)
		b.AddUint8LengthPrefixed(func(n *cryptobyte.Builder) { n.AddBytes([]byte(publicName)) })
		b.AddUint16(0)
	})
	echConfig, err := builder.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	var listBuilder cryptobyte.Builder
	listBuilder.AddUint16LengthPrefixed(func(b *cryptobyte.Builder) { b.AddBytes(echConfig) })
	echList, err := listBuilder.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	packet, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ready := make(chan struct{})
	dnsServer := &dns.Server{PacketConn: packet, NotifyStartedFunc: func() { close(ready) },
		Handler: dns.HandlerFunc(func(w dns.ResponseWriter, query *dns.Msg) {
			response := new(dns.Msg)
			response.SetReply(query)
			response.Answer = []dns.RR{&dns.HTTPS{SVCB: dns.SVCB{
				Hdr:      dns.RR_Header{Name: dns.Fqdn(publicName), Rrtype: dns.TypeHTTPS, Class: dns.ClassINET, Ttl: 60},
				Priority: 1, Target: ".", Value: []dns.SVCBKeyValue{&dns.SVCBECHConfig{ECH: echList}},
			}}}
			if err := w.WriteMsg(response); err != nil {
				t.Errorf("own ECH DNS response: %v", err)
			}
		})}
	go func() {
		if err := dnsServer.ActivateAndServe(); err != nil {
			t.Errorf("own ECH DNS server: %v", err)
		}
	}()
	<-ready
	t.Cleanup(func() { dnsServer.Shutdown() })
	dnsURL := "udp://" + packet.LocalAddr().String()
	cacheKey := ECHCacheKey(dnsURL, publicName, nil)
	t.Cleanup(func() { GlobalECHConfigCache.Delete(cacheKey) })
	generated, _ := cert.MustGenerate(nil, cert.CommonName(hiddenName), cert.DNSNames(hiddenName, publicName))
	pemCert, pemKey := generated.ToPEM()
	keyPair, err := gotls.X509KeyPair(pemCert, pemKey)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || !r.TLS.ECHAccepted || r.TLS.ServerName != hiddenName {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		io.WriteString(w, "sni=encrypted")
	}))
	server.TLS = &gotls.Config{MinVersion: gotls.VersionTLS13, Certificates: []gotls.Certificate{keyPair},
		EncryptedClientHelloKeys: []gotls.EncryptedClientHelloKey{{Config: echConfig, PrivateKey: privateKey.Bytes(), SendAsRetry: true}}}
	server.StartTLS()
	defer server.Close()
	root, err := x509.ParseCertificate(keyPair.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	trust := x509.NewCertPool()
	trust.AddCert(root)
	config := &Config{
		ServerName:    hiddenName,
		EchConfigList: publicName + "+" + dnsURL,
	}
	// test concurrent Dial(to test cache problem)
	wg := sync.WaitGroup{}
	for range 10 {
		wg.Go(func() {
			TLSConfig := config.GetTLSConfig()
			TLSConfig.RootCAs = trust
			TLSConfig.NextProtos = []string{"http/1.1"}
			client := &http.Client{
				Timeout: 10 * time.Second,
				Transport: &http.Transport{
					TLSClientConfig: TLSConfig,
				},
			}
			resp, err := client.Get(server.URL)
			if err != nil {
				t.Errorf("own ECH handshake: %v", err)
				return
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Errorf("own ECH response: %v", err)
				return
			}
			if !strings.Contains(string(body), "sni=encrypted") {
				t.Error("ECH Dial success but SNI is not encrypted")
			}
		})
	}
	wg.Wait()
	// check cache
	echConfigCache, ok := GlobalECHConfigCache.Load(cacheKey)
	if !ok {
		t.Error("ECH config cache not found")
	}
	ok = echConfigCache.UpdateLock.TryLock()
	if !ok {
		t.Error("ECH config cache dead lock detected")
	}
	echConfigCache.UpdateLock.Unlock()
	configRecord := echConfigCache.configRecord.Load()
	if configRecord == nil {
		t.Error("ECH config record not found in cache")
	}
}

func TestECHDialFail(t *testing.T) {
	config := &Config{
		ServerName:    "cloudflare.com",
		EchConfigList: "udp://127.0.0.1:0",
	}
	tlsConfig := config.GetTLSConfig()
	ApplyECH(config, tlsConfig)
	if !slices.Equal(tlsConfig.EncryptedClientHelloConfigList, []byte{1, 1, 4, 5, 1, 4}) {
		t.Error("ECH config should be invalid when query failed", " but got ", tlsConfig.EncryptedClientHelloConfigList)
	}
}

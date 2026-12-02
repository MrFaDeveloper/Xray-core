package tls_test

import (
	gotls "crypto/tls"
	"crypto/x509"
	"testing"

	"github.com/xtls/xray-core/common/protocol/tls/cert"
	. "github.com/xtls/xray-core/transport/internet/tls"
)

func enciphermentCert(t *testing.T, cn string, dns ...string) *Certificate {
	t.Helper()
	ct, _ := cert.MustGenerate(nil, cert.CommonName(cn), cert.DNSNames(dns...), cert.KeyUsage(x509.KeyUsageDigitalSignature))
	c := ParseCertificate(ct)
	c.Usage = Certificate_ENCIPHERMENT
	return c
}

func leafCN(t *testing.T, c *gotls.Certificate) string {
	t.Helper()
	if c == nil || len(c.Certificate) == 0 {
		t.Fatal("no certificate returned")
	}
	leaf, err := x509.ParseCertificate(c.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	return leaf.Subject.CommonName
}

// A node serves several names; each must resolve to its own certificate,
// including names listed only as SANs and wildcard SANs.
func TestCertificateNameResolution(t *testing.T) {
	config := &Config{Certificate: []*Certificate{
		enciphermentCert(t, "a.example.com", "a.example.com", "www.a.example.com"),
		enciphermentCert(t, "b.example.com", "b.example.com", "*.b.example.com"),
	}}
	tlsConfig := config.GetTLSConfig()

	for _, tc := range []struct {
		sni  string
		want string
	}{
		{"a.example.com", "a.example.com"},
		{"www.a.example.com", "a.example.com"},
		{"b.example.com", "b.example.com"},
		{"x.b.example.com", "b.example.com"}, // wildcard SAN
		{"A.EXAMPLE.COM", "a.example.com"},   // SNI is case-insensitive
	} {
		got, err := tlsConfig.GetCertificate(&gotls.ClientHelloInfo{ServerName: tc.sni})
		if err != nil {
			t.Fatalf("%s: %v", tc.sni, err)
		}
		if cn := leafCN(t, got); cn != tc.want {
			t.Errorf("%s: got certificate for %q, want %q", tc.sni, cn, tc.want)
		}
	}
}

// An unknown name falls back to the first certificate unless the config
// rejects unknown SNI.
func TestCertificateUnknownName(t *testing.T) {
	config := &Config{Certificate: []*Certificate{
		enciphermentCert(t, "first.example.com", "first.example.com"),
		enciphermentCert(t, "second.example.com", "second.example.com"),
	}}

	got, err := config.GetTLSConfig().GetCertificate(&gotls.ClientHelloInfo{ServerName: "unknown.example.com"})
	if err != nil {
		t.Fatalf("fallback failed: %v", err)
	}
	if cn := leafCN(t, got); cn != "first.example.com" {
		t.Errorf("fallback returned %q, want the first certificate", cn)
	}

	config.RejectUnknownSni = true
	if _, err := config.GetTLSConfig().GetCertificate(&gotls.ClientHelloInfo{ServerName: "unknown.example.com"}); err == nil {
		t.Fatal("unknown SNI was accepted although the config rejects it")
	}
}

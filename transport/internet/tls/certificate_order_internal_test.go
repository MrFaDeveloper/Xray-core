package tls

import (
	gotls "crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"testing"
)

func TestOrderedSNICertificateSelection(t *testing.T) {
	makeCert := func(cn, san string) *gotls.Certificate {
		return &gotls.Certificate{Leaf: &x509.Certificate{
			Subject: pkix.Name{CommonName: cn}, DNSNames: []string{san},
		}}
	}
	wild := makeCert("unrelated.invalid", "*.fixture.invalid")
	exact := makeCert("x.fixture.invalid", "host")
	catch := makeCert("*", "unused.invalid")
	certs := []*gotls.Certificate{wild, exact, catch}
	selectCert := getNewGetCertificateFunc(certs, true)
	check := func(sni string, expected *gotls.Certificate) {
		t.Helper()
		got, err := selectCert(&gotls.ClientHelloInfo{ServerName: sni})
		if got != expected || (err != nil) != (expected == nil) {
			t.Fatalf("unexpected selection for SNI %q, err=%v", sni, err)
		}
	}
	check("X.Fixture.Invalid", wild)
	check("inner.x.fixture.invalid", nil)
	check("host", exact)
	check("other", catch)
	check("", catch)
	certs[0] = makeCert("rotated.invalid", "x.fixture.invalid")
	check("x.fixture.invalid", certs[0])
	check("y.fixture.invalid", nil)
	certs[0] = makeCert("X.FIXTURE.INVALID", "UPPER.FIXTURE.INVALID")
	check("x.fixture.invalid", exact)
	check("upper.fixture.invalid", nil)
}

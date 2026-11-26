package dns

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"io"
	"net/url"
	"slices"
	"testing"
	"time"

	"github.com/apernet/quic-go"
	"github.com/google/go-cmp/cmp"
	"github.com/xtls/xray-core/common/protocol/tls/cert"
	dnsfeature "github.com/xtls/xray-core/features/dns"
	"golang.org/x/net/dns/dnsmessage"
)

func TestQUICNameServer(t *testing.T) {
	for _, tc := range []struct {
		name   string
		option dnsfeature.IPOption
		want   []string
	}{
		{"dual-stack", dnsfeature.IPOption{IPv4Enable: true, IPv6Enable: true}, []string{"192.0.2.17", "2001:db8::17"}},
		{"IPv4", dnsfeature.IPOption{IPv4Enable: true}, []string{"192.0.2.17"}},
		{"IPv6", dnsfeature.IPOption{IPv6Enable: true}, []string{"2001:db8::17"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			server := localQUICNameServer(t, ctx)
			for _, attempt := range []string{"query", "cached query"} {
				ips, _, err := server.QueryIP(ctx, "example.test", tc.option)
				if err != nil {
					t.Fatalf("%s: %v", attempt, err)
				}
				got := make([]string, 0, len(ips))
				for _, ip := range ips {
					got = append(got, ip.String())
				}
				slices.Sort(got)
				if diff := cmp.Diff(tc.want, got); diff != "" {
					t.Fatalf("%s (-want +got):\n%s", attempt, diff)
				}
			}
		})
	}
}

func localQUICNameServer(t *testing.T, ctx context.Context) *QUICNameServer {
	t.Helper()
	crt, err := cert.Generate(nil, cert.DNSNames("localhost"))
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(crt.Certificate)
	if err != nil {
		t.Fatal(err)
	}
	key, err := x509.ParsePKCS8PrivateKey(crt.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := quic.ListenAddr("127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{crt.Certificate}, PrivateKey: key}},
		NextProtos:   []string{NextProtoDQ},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		conn, err := listener.Accept(ctx)
		if err != nil {
			return
		}
		for {
			stream, err := conn.AcceptStream(ctx)
			if err != nil {
				return
			}
			answerQUICDNS(stream)
		}
	}()

	roots := x509.NewCertPool()
	roots.AddCert(parsed)
	conn, err := quic.DialAddr(ctx, listener.Addr().String(), &tls.Config{
		RootCAs: roots, ServerName: "localhost", NextProtos: []string{NextProtoDQ},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.CloseWithError(0, "") })
	server, err := NewQUICNameServer(&url.URL{Scheme: "quic", Host: listener.Addr().String()}, false, false, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Use the locally trusted connection while exercising the DNS-over-QUIC exchange.
	server.connection = conn
	return server
}

func answerQUICDNS(stream *quic.Stream) {
	defer stream.Close()
	var size uint16
	if err := binary.Read(stream, binary.BigEndian, &size); err != nil {
		return
	}
	wire := make([]byte, size)
	if _, err := io.ReadFull(stream, wire); err != nil {
		return
	}
	var query dnsmessage.Message
	if err := query.Unpack(wire); err != nil || len(query.Questions) != 1 {
		return
	}
	question := query.Questions[0]
	answer := dnsmessage.Resource{
		Header: dnsmessage.ResourceHeader{Name: question.Name, Type: question.Type, Class: question.Class, TTL: 60},
	}
	switch question.Type {
	case dnsmessage.TypeA:
		answer.Body = &dnsmessage.AResource{A: [4]byte{192, 0, 2, 17}}
	case dnsmessage.TypeAAAA:
		answer.Body = &dnsmessage.AAAAResource{AAAA: [16]byte{0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x17}}
	default:
		return
	}
	query.Header.Response = true
	query.Answers = []dnsmessage.Resource{answer}
	wire, err := query.Pack()
	if err != nil {
		return
	}
	framed := binary.BigEndian.AppendUint16(nil, uint16(len(wire)))
	_, _ = stream.Write(append(framed, wire...))
}

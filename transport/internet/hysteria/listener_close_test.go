package hysteria

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/apernet/quic-go"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol/tls/cert"
	"github.com/xtls/xray-core/transport/internet"
	xtls "github.com/xtls/xray-core/transport/internet/tls"
)

func TestListenerCloseNotifiesAcceptedPeers(t *testing.T) {
	const name = "listener.test"
	generated, _ := cert.MustGenerate(nil, cert.DNSNames(name))
	leaf, err := x509.ParseCertificate(generated.Certificate)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	cfg := xtls.ParseCertificate(generated)
	cfg.OneTimeLoading = true
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	listener, err := Listen(ctx, xnet.LocalHostIP, 0, &internet.MemoryStreamConfig{
		ProtocolSettings: &Config{Auth: "test"},
		SecuritySettings: &xtls.Config{Certificate: []*xtls.Certificate{cfg}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	closeListener := sync.OnceValue(listener.Close)
	t.Cleanup(func() { _ = closeListener() })
	var peers []*quic.Conn
	for range 24 {
		client, err := quic.DialAddr(ctx, listener.Addr().String(), &tls.Config{
			ServerName: name, RootCAs: roots, NextProtos: []string{"h3"},
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		peers = append(peers, client)
		t.Cleanup(func() { _ = client.CloseWithError(0, "") })
	}
	for {
		n := 0
		listener.(*Listener).active.Range(func(_, _ any) bool { n++; return true })
		if n == len(peers) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("server did not accept all peers")
		case <-time.After(time.Millisecond):
		}
	}
	if err := closeListener(); err != nil {
		t.Fatal(err)
	}
	for _, peer := range peers {
		select {
		case <-peer.Context().Done():
			var remote *quic.ApplicationError
			if !errors.As(context.Cause(peer.Context()), &remote) || !remote.Remote || remote.ErrorCode != closeErrCodeOK {
				t.Fatalf("peer closed with %v", context.Cause(peer.Context()))
			}
		case <-ctx.Done():
			t.Fatal("missing remote CONNECTION_CLOSE")
		}
	}
}

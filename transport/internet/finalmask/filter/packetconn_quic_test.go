//go:build darwin || linux || freebsd

package filter

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apernet/quic-go"
	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/protocol/tls/cert"
	"golang.org/x/net/ipv4"
)

type quicReadBatchObserver struct {
	*udpPacketConn
	successfulReads atomic.Int64
}

func (c *quicReadBatchObserver) ReadBatch(messages []ipv4.Message, flags int) (int, error) {
	n, err := c.udpPacketConn.ReadBatch(messages, flags)
	if n > 0 {
		c.successfulReads.Add(1)
	}
	return n, err
}

type quicReadFromObserver struct {
	net.PacketConn
	successfulReads atomic.Int64
}

func (c *quicReadFromObserver) ReadFrom(p []byte) (int, net.Addr, error) {
	n, addr, err := c.PacketConn.ReadFrom(p)
	if n > 0 && err == nil {
		c.successfulReads.Add(1)
	}
	return n, addr, err
}

func runFinalMaskQUICExchange(t *testing.T, useOOB bool) (int64, int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rawServer, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer rawServer.Close()

	allowed, err := geodata.ParseIPRules([]string{"127.0.0.0/8"})
	if err != nil {
		t.Fatal(err)
	}
	wrapped, err := (&Config{AllowedSourceIps: allowed}).WrapPacketConnServer(rawServer, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var batchObserver *quicReadBatchObserver
	var readFromObserver *quicReadFromObserver
	var serverPacketConn net.PacketConn
	if useOOB {
		udpConn, ok := wrapped.(*udpPacketConn)
		if !ok {
			t.Fatalf("opt-in server wrapper is %T, want *udpPacketConn", wrapped)
		}
		batchObserver = &quicReadBatchObserver{udpPacketConn: udpConn}
		serverPacketConn = batchObserver
	} else {
		if _, ok := wrapped.(interface {
			ReadBatch([]ipv4.Message, int) (int, error)
		}); ok {
			t.Fatalf("ReadBatch unexpectedly exposed with XRAY_FINALMASK_FILTER_UDPOOB=0: %T", wrapped)
		}
		readFromObserver = &quicReadFromObserver{PacketConn: wrapped}
		serverPacketConn = readFromObserver
	}

	keyPair, _ := cert.MustGenerate(nil)
	privateKey, err := x509.ParsePKCS8PrivateKey(keyPair.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	serverTLS := &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{keyPair.Certificate}, PrivateKey: privateKey}},
		NextProtos:   []string{"xray-finalmask-quic-caller-test"},
		MinVersion:   tls.VersionTLS13,
	}
	clientTLS := &tls.Config{
		InsecureSkipVerify: true, // The certificate is generated locally for this loopback-only test.
		NextProtos:         []string{"xray-finalmask-quic-caller-test"},
		MinVersion:         tls.VersionTLS13,
	}
	quicConfig := &quic.Config{MaxIdleTimeout: 5 * time.Second, DisablePathMTUDiscovery: true}
	serverTransport := &quic.Transport{Conn: serverPacketConn, DisableGSO: true}
	listener, err := serverTransport.Listen(serverTLS, quicConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	defer serverTransport.Close()

	const payload = "finalmask QUIC loopback payload"
	const response = "finalmask QUIC loopback response"
	type serverOutcome struct {
		conn *quic.Conn
		err  error
	}
	serverResult := make(chan serverOutcome, 1)
	go func() {
		conn, err := listener.Accept(ctx)
		if err != nil {
			serverResult <- serverOutcome{err: err}
			return
		}
		stream, err := conn.AcceptStream(ctx)
		if err != nil {
			_ = conn.CloseWithError(1, "server failed to accept stream")
			serverResult <- serverOutcome{err: err}
			return
		}
		got, err := io.ReadAll(stream)
		if err == nil && !bytes.Equal(got, []byte(payload)) {
			err = io.ErrUnexpectedEOF
		}
		if err == nil {
			_, err = stream.Write([]byte(response))
		}
		if closeErr := stream.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			_ = conn.CloseWithError(1, "server stream exchange failed")
			serverResult <- serverOutcome{err: err}
			return
		}
		serverResult <- serverOutcome{conn: conn}
	}()

	rawClient, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer rawClient.Close()
	clientTransport := &quic.Transport{Conn: rawClient, DisableGSO: true}
	defer clientTransport.Close()
	clientConn, err := clientTransport.Dial(ctx, listener.Addr(), clientTLS, quicConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer clientConn.CloseWithError(0, "")
	stream, err := clientConn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Write([]byte(payload)); err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	gotResponse, err := io.ReadAll(stream)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotResponse, []byte(response)) {
		t.Fatalf("QUIC response changed: got %q, want %q", gotResponse, response)
	}
	select {
	case outcome := <-serverResult:
		if outcome.err != nil {
			t.Fatal(outcome.err)
		}
		defer outcome.conn.CloseWithError(0, "")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	if batchObserver != nil {
		return batchObserver.successfulReads.Load(), 0
	}
	return 0, readFromObserver.successfulReads.Load()
}

func TestQUICTransportUsesFinalMaskReadBatch(t *testing.T) {
	t.Run("opt-in ReadBatch", func(t *testing.T) {
		t.Setenv("XRAY_FINALMASK_FILTER_UDPOOB", "1")
		t.Setenv("QUIC_GO_ENABLE_UDP_GRO_RX", "0")
		batchReads, readFromReads := runFinalMaskQUICExchange(t, true)
		if batchReads == 0 {
			t.Fatal("QUIC handshake and payload succeeded without an observable successful FinalMask ReadBatch call")
		}
		if readFromReads != 0 {
			t.Fatalf("opt-in QUIC path used ReadFrom %d times", readFromReads)
		}
	})

	t.Run("flag-off ReadFrom control", func(t *testing.T) {
		t.Setenv("XRAY_FINALMASK_FILTER_UDPOOB", "0")
		t.Setenv("QUIC_GO_ENABLE_UDP_GRO_RX", "0")
		batchReads, readFromReads := runFinalMaskQUICExchange(t, false)
		if batchReads != 0 {
			t.Fatalf("flag-off control unexpectedly used ReadBatch %d times", batchReads)
		}
		if readFromReads == 0 {
			t.Fatal("flag-off QUIC handshake and payload completed without an observable ReadFrom call")
		}
	})
}

package tls_test

import (
	"bytes"
	gotls "crypto/tls"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/protocol/tls/cert"
	xtls "github.com/xtls/xray-core/transport/internet/tls"
)

func TestServerCertificateReloadPublishesImmutableSnapshots(t *testing.T) {
	first, _ := cert.MustGenerate(nil, cert.CommonName("reload.example"), cert.DNSNames("reload.example"))
	second, _ := cert.MustGenerate(nil, cert.CommonName("reload.example"), cert.DNSNames("reload.example"))
	firstPEM, firstKey := first.ToPEM()
	secondPEM, secondKey := second.ToPEM()
	firstPair, err := gotls.X509KeyPair(firstPEM, firstKey)
	if err != nil {
		t.Fatal(err)
	}
	secondPair, err := gotls.X509KeyPair(secondPEM, secondKey)
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	certPath, keyPath := filepath.Join(directory, "cert.pem"), filepath.Join(directory, "key.pem")
	write := func(path string, data []byte) {
		t.Helper()
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(certPath, firstPEM)
	write(keyPath, firstKey)
	entry := &xtls.Certificate{Certificate: firstPEM, Key: firstKey, CertificatePath: certPath, KeyPath: keyPath, OcspStapling: 1}
	config := (&xtls.Config{Certificate: []*xtls.Certificate{entry}, RejectUnknownSni: true}).GetTLSConfig()
	hello := &gotls.ClientHelloInfo{ServerName: "reload.example"}
	initial, err := config.GetCertificate(hello)
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var readers sync.WaitGroup
	defer func() { close(stop); readers.Wait() }()
	for range 4 {
		readers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				current, err := config.GetCertificate(hello)
				if err != nil || current == nil || len(current.Certificate) == 0 {
					t.Errorf("invalid certificate during reload: %v", err)
					return
				}
				if !bytes.Equal(current.Certificate[0], firstPair.Certificate[0]) && !bytes.Equal(current.Certificate[0], secondPair.Certificate[0]) {
					t.Error("partial certificate published")
					return
				}
				time.Sleep(100 * time.Microsecond)
			}
		})
	}
	write(certPath, secondPEM)
	write(keyPath, secondKey)
	deadline := time.Now().Add(5 * time.Second)
	for {
		current, err := config.GetCertificate(hello)
		if err == nil && bytes.Equal(current.Certificate[0], secondPair.Certificate[0]) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("new certificate was not published")
		}
		time.Sleep(time.Millisecond)
	}
	if !bytes.Equal(initial.Certificate[0], firstPair.Certificate[0]) {
		t.Fatal("already returned certificate mutated")
	}
	if !bytes.Equal(entry.Certificate, firstPEM) || !bytes.Equal(entry.Key, firstKey) {
		t.Fatal("shared protobuf mutated by reload")
	}
}

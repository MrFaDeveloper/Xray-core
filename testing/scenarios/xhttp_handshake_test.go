package scenarios

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/policy"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/testing/servers/tcp"
)

func TestXHTTPHandshakeDeadline(t *testing.T) {
	const handshake = time.Second
	user := wlUser{email: "handshake-test", id: newUUID()}
	port, clientPort := tcp.PickPort(), tcp.PickPort()
	server := wlServerConfig(tcp.PickPort(), port, tcp.PickPort(), []wlUser{user})
	server.Inbound = server.Inbound[1:2]
	server.App = []*serial.TypedMessage{serial.ToTypedMessage(&policy.Config{
		Level: map[uint32]*policy.Policy{
			0: {Timeout: &policy.Policy_Timeout{Handshake: &policy.Second{Value: 1}}},
		},
	})}
	echo := tcp.Server{MsgProcessor: xor}
	target, err := echo.Start()
	if err != nil {
		t.Fatal(err)
	}
	defer echo.Close()
	config := wlClientConfig(clientPort, port, "/plain/", target, user)
	for _, cfg := range []*core.Config{server, config} {
		instance, err := core.New(withDefaultApps(cfg))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { instance.Close() })
		if err := instance.Start(); err != nil {
			t.Fatal(err)
		}
	}

	client := &http.Client{Timeout: 5 * handshake}
	for _, mode := range []string{"download-only", "packet-up", "stream-up"} {
		t.Run(mode, func(t *testing.T) {
			path := "/plain/" + newUUID()
			url := fmt.Sprintf("http://127.0.0.1:%d%s", port, path)
			query := "?x_padding=" + strings.Repeat("X", 120)
			download, err := client.Get(url + query)
			if err != nil {
				t.Fatal(err)
			}
			defer download.Body.Close()
			if download.StatusCode != http.StatusOK {
				t.Fatalf("download status = %d", download.StatusCode)
			}
			var upload net.Conn
			switch mode {
			case "packet-up":
				post, err := client.Post(url+"/0"+query, "application/octet-stream", bytes.NewReader([]byte{0}))
				if err != nil {
					t.Fatal(err)
				}
				post.Body.Close()
				if post.StatusCode != http.StatusOK {
					t.Fatalf("upload status = %d", post.StatusCode)
				}
			case "stream-up":
				upload, err = net.DialTCP("tcp", nil, &net.TCPAddr{IP: []byte{127, 0, 0, 1}, Port: int(port)})
				if err != nil {
					t.Fatal(err)
				}
				defer upload.Close()
				if _, err := fmt.Fprintf(upload, "POST %s HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n1\r\n\x00\r\n", path+query); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := download.Body.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
				t.Fatalf("incomplete handshake was not closed by the server: %v", err)
			}
			if upload != nil {
				if err := upload.SetReadDeadline(time.Now().Add(2 * handshake)); err != nil {
					t.Fatal(err)
				}
				if _, err := io.ReadAll(upload); err != nil {
					t.Fatalf("incomplete upload was not closed by the server: %v", err)
				}
			}
		})
	}

	conn, err := net.DialTCP("tcp", nil, &net.TCPAddr{IP: []byte{127, 0, 0, 1}, Port: int(clientPort)})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for i, payload := range [][]byte{[]byte("before"), []byte("after")} {
		if i != 0 {
			time.Sleep(2 * handshake)
		}
		if err := conn.SetDeadline(time.Now().Add(5 * handshake)); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Write(payload); err != nil {
			t.Fatal(err)
		}
		reply := make([]byte, len(payload))
		if _, err := io.ReadFull(conn, reply); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(reply, xor(payload)) {
			t.Fatalf("reply = %q", reply)
		}
	}
}

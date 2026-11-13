package splithttp

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/signal/done"
	"github.com/xtls/xray-core/transport/internet/stat"
)

func ownershipHandler(t *testing.T) (*requestHandler, *httpSession) {
	t.Helper()
	config := &Config{Path: "/test", UplinkDataKey: "X-Data", UplinkDataPlacement: PlacementAuto, XPaddingBytes: &RangeConfig{From: 1, To: 1}, ScMaxEachPostBytes: &RangeConfig{From: 65536, To: 65536}}
	h := &requestHandler{config: config, path: config.GetNormalizedPath(), ln: &Listener{config: config}, sessionMu: &sync.Mutex{}}
	s := &httpSession{uploadQueue: NewUploadQueue(10), isFullyConnected: done.New()}
	h.sessions.Store("session", s)
	t.Cleanup(func() { s.uploadQueue.Close() })
	return h, s
}

func ownershipRequest(method, seq string, body io.Reader) *http.Request {
	path := "/test/session/" + seq + "?x_padding=X"
	r := httptest.NewRequest(method, path, body)
	r.Header.Set("X-Padding", "X")
	return r
}

type readFailure struct{}

func (readFailure) Read(p []byte) (int, error) {
	copy(p, "partial")
	return 7, errors.New("body interrupted")
}

func TestPacketUpEarlyErrorsAndPayloadPlacement(t *testing.T) {
	for _, test := range []struct {
		name, seq string
		body      io.Reader
		length    int64
		header    string
		want      int
		expected  []byte
	}{
		{name: "invalid sequence", seq: "invalid", body: bytes.NewReader([]byte("payload")), length: 7, want: 500},
		{name: "partial body error", seq: "0", body: readFailure{}, length: 64, want: 400},
		{name: "declared oversize", seq: "0", body: bytes.NewReader([]byte("payload")), length: 65537, want: 413},
		{name: "unknown oversize", seq: "0", body: bytes.NewReader(bytes.Repeat([]byte{1}, 65537)), length: -1, want: 413},
		{name: "unknown length accepted", seq: "0", body: bytes.NewReader([]byte("payload")), length: -1, want: 200, expected: []byte("payload")},
		{name: "body accepted", seq: "0", body: bytes.NewReader([]byte("payload")), length: 7, want: 200, expected: []byte("payload")},
		{name: "combined placements", seq: "0", body: bytes.NewReader([]byte("body")), length: 4, header: "head", want: 200, expected: []byte("headbody")},
	} {
		t.Run(test.name, func(t *testing.T) {
			h, s := ownershipHandler(t)
			request := ownershipRequest("POST", test.seq, test.body)
			request.ContentLength = test.length
			if test.header != "" {
				request.Header.Set("X-Data-0", base64.RawURLEncoding.EncodeToString([]byte(test.header)))
			}
			recorder := httptest.NewRecorder()
			h.ServeHTTP(recorder, request)
			if recorder.Code != test.want {
				t.Fatalf("status %d, want %d", recorder.Code, test.want)
			}
			if test.want != 200 {
				if len(s.uploadQueue.pushedPackets) != 0 {
					t.Fatal("rejected body was transferred to the queue")
				}
				return
			}
			got := make([]byte, len(test.expected))
			timeout := time.AfterFunc(time.Second, func() { s.uploadQueue.Close() })
			defer timeout.Stop()
			if _, err := io.ReadFull(s.uploadQueue, got); err != nil || !bytes.Equal(got, test.expected) {
				t.Fatalf("payload %q: %v", got, err)
			}
		})
	}
}

func TestPacketUpRejectedPushRetainsNoQueuePayload(t *testing.T) {
	h, s := ownershipHandler(t)
	s.uploadQueue.Close()
	recorder := httptest.NewRecorder()
	h.ServeHTTP(recorder, ownershipRequest("POST", "0", bytes.NewReader([]byte("payload"))))
	if recorder.Code != 500 || len(s.uploadQueue.pushedPackets) != 0 {
		t.Fatalf("status=%d queued=%d", recorder.Code, len(s.uploadQueue.pushedPackets))
	}
}

func TestPacketUpGetCancellationClosesAndRemovesSession(t *testing.T) {
	h, s := ownershipHandler(t)
	owner := getPayloadBuffer(65536)
	b := owner.data
	if err := s.uploadQueue.Push(Packet{Seq: 1, Payload: b, pooled: owner}); err != nil {
		t.Fatal(err)
	}
	accepted := make(chan stat.Connection, 1)
	h.ln.addConn = func(c stat.Connection) { accepted <- c }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	request := ownershipRequest("GET", "", nil).WithContext(ctx)
	returned := make(chan struct{})
	go func() { h.ServeHTTP(httptest.NewRecorder(), request); close(returned) }()
	select {
	case <-accepted:
	case <-time.After(time.Second):
		t.Fatal("GET did not register connection")
	}
	cancel()
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("GET cancellation did not finish")
	}
	if !s.uploadQueue.closed.Done() || len(s.uploadQueue.pushedPackets) != 0 {
		t.Fatal("GET left queue open or retained payload")
	}
	if _, exists := h.sessions.Load("session"); exists {
		t.Fatal("GET retained its session")
	}
}

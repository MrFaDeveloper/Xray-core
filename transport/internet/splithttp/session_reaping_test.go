package splithttp

import (
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"weak"

	"github.com/xtls/xray-core/transport/internet/stat"
)

func completedSession(t testing.TB) weak.Pointer[httpSession] {
	t.Helper()
	config := &Config{Path: "/xhttp/"}
	handler := &requestHandler{
		host:      "test.example",
		path:      config.Path,
		config:    config,
		sessionMu: new(sync.Mutex),
		ln: &Listener{
			config: config,
			addConn: func(conn stat.Connection) {
				defer conn.Close()
				if _, err := conn.Write([]byte("response")); err != nil {
					t.Error(err)
				}
			},
		},
	}
	const sessionID = "ordinary-client-session"
	session := weak.Make(handler.upsertSession(sessionID))
	pr := "/xhttp/" + sessionID + "?x_padding=" + strings.Repeat("X", 100)
	request := httptest.NewRequest(http.MethodGet, "http://test.example"+pr, nil)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK || recorder.Body.String() != "response" {
		t.Fatalf("download returned %d %q", recorder.Code, recorder.Body.String())
	}
	if _, found := handler.sessions.Load(sessionID); found {
		t.Fatal("closed download is still registered")
	}
	return session
}

func TestCompletedDownloadReleasesSessionBeforeReapTimeout(t *testing.T) {
	session := completedSession(t)
	for range 4 {
		runtime.GC()
		if session.Value() == nil {
			return
		}
	}
	t.Fatal("completed session is still retained after collection")
}

func TestExpireIncompleteSessionKeepsReplacement(t *testing.T) {
	handler := &requestHandler{sessionMu: new(sync.Mutex), ln: &Listener{config: &Config{}}}
	old := handler.upsertSession("id")
	defer old.reapTimer.Stop()
	handler.sessions.CompareAndDelete("id", old)
	replacement := handler.upsertSession("id")
	defer replacement.reapTimer.Stop()

	handler.expireSession("id", old)

	if old.startDownload() || !old.uploadQueue.closed.Done() {
		t.Fatal("expired session can still accept a download")
	}
	published, ok := handler.sessions.Load("id")
	if !ok || published != replacement || !replacement.startDownload() {
		t.Fatal("reaper affected the replacement session")
	}
	handler.expireSession("id", replacement)
	if replacement.uploadQueue.closed.Done() {
		t.Fatal("reaper closed an active download")
	}
}

package hysteria

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/xtls/xray-core/transport/internet"
)

func TestMasqueradeBBROptIn(t *testing.T) {
	for _, value := range []string{"", "0", "true", "yes", "1 "} {
		t.Setenv("XRAY_H3_MASQUERADE_BBR", value)
		if masqueradeBBREnabled() {
			t.Fatalf("unexpected activation for %q", value)
		}
	}
	t.Setenv("XRAY_H3_MASQUERADE_BBR", "1")
	if !masqueradeBBREnabled() {
		t.Fatal("explicit opt-in was ignored")
	}
}

func TestMasqueradeControllerSelection(t *testing.T) {
	for _, tc := range []struct {
		name       string
		enabled    bool
		congestion string
		want       bool
	}{
		{"default", false, "", false},
		{"explicit-reno", true, "reno", false},
		{"default-with-opt-in", true, "", true},
		{"bbr", true, "bbr", true},
		{"negotiated-brutal", true, "brutal", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := Listener{masqBBR: tc.enabled, quicParams: &internet.QuicParams{Congestion: tc.congestion}}
			if got := l.newHTTPHandler(nil).masqCongestion != nil; got != tc.want {
				t.Fatalf("controller installed: got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestMasqueradeControllerOncePreservesResponse(t *testing.T) {
	var configured atomic.Int32
	h := &httpHandler{
		masqCongestion: func() { configured.Add(1) },
		masqHandler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if configured.Load() != 1 {
				t.Error("response started before controller configuration")
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Cache-Control", "no-store")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
		}),
	}
	var requests sync.WaitGroup
	for range 24 {
		requests.Go(func() {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "https://storage.example/api/v2/files", nil))
			if w.Code != http.StatusUnauthorized || w.Body.String() != `{"error":"unauthorized"}` ||
				w.Header().Get("Content-Type") != "application/json" || w.Header().Get("Cache-Control") != "no-store" {
				t.Error("ordinary HTTP response changed")
			}
		})
	}
	requests.Wait()
	if configured.Load() != 1 {
		t.Fatalf("controller configured %d times", configured.Load())
	}
}

func TestMasqueradeControllerDoesNotReplaceAuthenticatedController(t *testing.T) {
	h := &httpHandler{auth: true, masqCongestion: func() { t.Fatal("authenticated controller replaced") }}
	h.configureMasqueradeCongestion()
	if h.masqCongestionConfigured {
		t.Fatal("authenticated connection marked as masquerade")
	}
}

func TestMasqueradeControllerPreservesHysteriaAuthentication(t *testing.T) {
	var configured int
	h := &httpHandler{
		config:         &Config{Auth: "owned-test-credential"},
		quicParams:     &internet.QuicParams{Congestion: "reno"},
		masqCongestion: func() { configured++ },
		masqHandler:    http.NotFoundHandler(),
	}
	// An invalid authentication request remains an ordinary masquerade response.
	r := httptest.NewRequest(http.MethodPost, "https://"+URLHost+URLPath, nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusNotFound || configured != 1 || h.auth {
		t.Fatal("invalid authentication changed fallback behavior")
	}
	r.Header.Set(RequestHeaderAuth, "owned-test-credential")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != StatusAuthOK || !h.auth || configured != 1 || w.Header().Get(ResponseHeaderUDPEnabled) != "false" {
		t.Fatal("Hysteria authentication changed")
	}
	h.configureMasqueradeCongestion()
	if configured != 1 {
		t.Fatal("masquerade overwrote the authenticated controller")
	}
}

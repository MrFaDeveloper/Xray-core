package splithttp

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestSessionExpiryLeavesReusedIDAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &requestHandler{ln: &Listener{config: &Config{}}, sessionMu: new(sync.Mutex)}
		first := h.upsertSession("same-id")
		// A late callback from the first session must not remove its replacement.
		h.sessions.CompareAndDelete("same-id", first)
		time.Sleep(time.Second)
		replacement := h.upsertSession("same-id")
		time.Sleep(29 * time.Second)
		synctest.Wait()
		if current, ok := h.sessions.Load("same-id"); !ok || current != replacement {
			t.Fatal("stale timer removed the new session")
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if _, ok := h.sessions.Load("same-id"); ok {
			t.Fatal("session without a download request did not expire")
		}
	})
}

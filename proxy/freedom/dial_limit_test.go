package freedom

import (
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
)

func TestDialLimiter(t *testing.T) {
	l := newDialLimiter(2)
	if !l.acquire("a") || !l.acquire("a") {
		t.Fatal("first two dials must pass")
	}
	if l.acquire("a") {
		t.Fatal("third concurrent dial must be rejected")
	}
	if !l.acquire("b") {
		t.Fatal("other keys are independent")
	}
	l.release("a")
	if !l.acquire("a") {
		t.Fatal("a released slot must be reusable")
	}
	l.release("a")
	l.release("a")
	l.release("b")
	if len(l.pending) != 0 {
		t.Fatalf("map must be empty after all releases: %v", l.pending)
	}
}

func TestDialLimiterDisabled(t *testing.T) {
	l := newDialLimiter(0)
	for i := 0; i < 1000; i++ {
		if !l.acquire("a") {
			t.Fatal("limit 0 must not reject")
		}
	}
	l.release("a")
}

func TestDialLimiterConcurrent(t *testing.T) {
	l := newDialLimiter(8)
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				if l.acquire("k") {
					l.mu.Lock()
					n := l.pending["k"]
					l.mu.Unlock()
					if n > 8 {
						t.Error("limit exceeded")
					}
					l.release("k")
				}
			}
		}()
	}
	wg.Wait()
	if len(l.pending) != 0 {
		t.Fatalf("leaked slots: %v", l.pending)
	}
}

func TestDialLimitKey(t *testing.T) {
	src := net.TCPDestination(net.ParseAddress("1.2.3.4"), 5)
	if k := dialLimitKey(&session.Inbound{Source: src, User: &protocol.MemoryUser{Email: "x"}}); k != "u:x" {
		t.Fatal(k)
	}
	if k := dialLimitKey(&session.Inbound{Source: src}); k != "a:1.2.3.4" {
		t.Fatal(k)
	}
	if k := dialLimitKey(nil); k != "" {
		t.Fatal(k)
	}
}

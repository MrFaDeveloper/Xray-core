package hysteria

import (
	"sync"
	"testing"

	"github.com/apernet/quic-go"
)

type fakeConn struct {
	mu     sync.Mutex
	closed bool
	reason string
}

func (f *fakeConn) CloseWithError(_ quic.ApplicationErrorCode, r string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed, f.reason = true, r
	return nil
}

func TestUserConnLimiterEvictsOldest(t *testing.T) {
	l := newUserConnLimiter(3)
	var cs []*fakeConn
	for i := 0; i < 5; i++ {
		c := &fakeConn{}
		cs = append(cs, c)
		evictConns(l.add("u1", c))
	}
	if !cs[0].closed || !cs[1].closed {
		t.Fatal("oldest connections were not evicted")
	}
	for _, c := range cs[2:] {
		if c.closed {
			t.Fatal("a connection within the limit was closed")
		}
	}
	if n := l.count("u1"); n != 3 {
		t.Fatalf("tracked %d, want 3", n)
	}
	// other users are independent
	evictConns(l.add("u2", &fakeConn{}))
	if l.count("u2") != 1 || l.count("u1") != 3 {
		t.Fatal("users are not tracked independently")
	}
	// removal (also of already evicted conns) keeps the bookkeeping exact
	for _, c := range cs {
		l.remove("u1", c)
	}
	if l.count("u1") != 0 || len(l.conns) != 1 {
		t.Fatalf("leftover state: %v", l.conns)
	}
}

func TestUserConnLimiterDisabled(t *testing.T) {
	for _, l := range []*userConnLimiter{nil, newUserConnLimiter(0)} {
		for i := 0; i < 10; i++ {
			if ev := l.add("u", &fakeConn{}); len(ev) != 0 {
				t.Fatal("disabled limiter evicted")
			}
		}
	}
	l := newUserConnLimiter(1)
	if ev := l.add("", &fakeConn{}); len(ev) != 0 || len(l.conns) != 0 {
		t.Fatal("anonymous (shared auth) connections must not be limited")
	}
}

func TestUserConnLimiterConcurrent(t *testing.T) {
	l := newUserConnLimiter(8)
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				c := &fakeConn{}
				evictConns(l.add("u", c))
				l.remove("u", c)
			}
		}()
	}
	wg.Wait()
	if l.count("u") != 0 {
		t.Fatalf("leftover %d", l.count("u"))
	}
}

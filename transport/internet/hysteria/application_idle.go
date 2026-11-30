package hysteria

import (
	"sync"
	"time"
)

// Transport PINGs keep a live TCP stream through a quiet spell. They must
// not keep an otherwise unused QUIC connection in the server's pool.
type applicationIdle struct {
	mu       sync.Mutex
	streams  int
	timeout  time.Duration
	deadline time.Time
	timer    *time.Timer
	stopped  bool
	expire   func()
}

func newApplicationIdle(timeout time.Duration, expire func()) *applicationIdle {
	a := &applicationIdle{timeout: timeout, expire: expire}
	a.mu.Lock()
	a.deadline = time.Now().Add(timeout)
	a.timer = time.AfterFunc(timeout, a.check)
	a.mu.Unlock()
	return a
}

func (a *applicationIdle) check() {
	a.mu.Lock()
	if a.stopped || a.streams != 0 {
		a.mu.Unlock()
		return
	}
	if delay := time.Until(a.deadline); delay > 0 {
		a.timer.Reset(delay)
		a.mu.Unlock()
		return
	}
	a.stopped = true
	a.mu.Unlock()
	a.expire()
}

func (a *applicationIdle) open() {
	if a == nil {
		return
	}
	a.mu.Lock()
	if a.streams == 0 {
		a.timer.Stop()
	}
	a.streams++
	a.mu.Unlock()
}

func (a *applicationIdle) closeStream() {
	if a == nil {
		return
	}
	a.mu.Lock()
	a.streams--
	if a.streams == 0 && !a.stopped {
		a.deadline = time.Now().Add(a.timeout)
		a.timer.Reset(a.timeout)
	}
	a.mu.Unlock()
}

func (a *applicationIdle) stop() {
	a.mu.Lock()
	a.stopped = true
	a.timer.Stop()
	a.mu.Unlock()
}

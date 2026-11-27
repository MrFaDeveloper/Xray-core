package splithttp

import (
	"sync"
	"testing"
)

func TestRouteStateCountsConcurrentLegsAndUnsubscribes(t *testing.T) {
	var state routeState
	direct1 := state.acquire("direct")
	direct2 := state.acquire("direct")
	active := make(map[string]bool)
	stop := state.subscribe(func(route string, on bool) { active[route] = on })
	if !active["direct"] || active["bridge"] {
		t.Fatal(active)
	}
	bridge := state.acquire("bridge")
	if !active["bridge"] || !active["direct"] {
		t.Fatal(active)
	}
	direct1()
	if !active["direct"] {
		t.Fatal("direct closed before final leg")
	}
	direct2()
	if active["direct"] || !active["bridge"] {
		t.Fatal(active)
	}
	stop()
	stop()
	bridge()
	bridge()
	if active["bridge"] {
		t.Fatal("unsubscribe failed to release bridge")
	}
}

func TestRouteStateConcurrentAcquireRelease(t *testing.T) {
	var state routeState
	var wg sync.WaitGroup
	stop := state.subscribe(func(string, bool) {})
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); close := state.acquire("bridge"); close() }()
	}
	wg.Wait()
	stop()
	if len(state.count) != 0 || len(state.listeners) != 0 {
		t.Fatal("route state leaked")
	}
}

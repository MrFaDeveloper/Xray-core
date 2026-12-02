package stats_test

import (
	"context"
	"testing"

	. "github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/features/stats"
)

func newTrafficManager(t *testing.T) *Manager {
	t.Helper()
	raw, err := common.CreateObject(context.Background(), &Config{})
	common.Must(err)
	m, ok := raw.(*Manager)
	if !ok {
		t.Fatalf("unexpected manager type %T", raw)
	}
	return m
}

// The cached pair must be the same object the registry holds, and asking twice
// must not register anything extra.
func TestUserTrafficCountersCached(t *testing.T) {
	m := newTrafficManager(t)

	up1, down1 := m.UserTrafficCounters("a@test", true, true)
	if up1 == nil || down1 == nil {
		t.Fatal("counters were not created")
	}

	up2, down2 := m.UserTrafficCounters("a@test", true, true)
	if up1 != up2 || down1 != down2 {
		t.Fatal("second call returned different counters")
	}

	registered, err := m.GetOrRegisterCounter("user>>>a@test>>>traffic>>>uplink")
	common.Must(err)
	if registered != up1 {
		t.Fatal("cached counter differs from the registered one")
	}

	up1.Add(10)
	if registered.Value() != 10 {
		t.Fatalf("cached counter is not the live one: %d", registered.Value())
	}
}

// A policy that asks only for downlink must not register an uplink counter, and
// a later policy that asks for uplink must pick it up.
func TestUserTrafficCountersRespectsPolicy(t *testing.T) {
	m := newTrafficManager(t)

	up, down := m.UserTrafficCounters("b@test", false, true)
	if up != nil {
		t.Fatal("uplink counter created although the policy did not ask for it")
	}
	if down == nil {
		t.Fatal("downlink counter missing")
	}

	up2, down2 := m.UserTrafficCounters("b@test", true, true)
	if up2 == nil {
		t.Fatal("uplink counter not created after the policy asked for it")
	}
	if down2 != down {
		t.Fatal("downlink counter changed when uplink was added")
	}
}

// Counters of different users must stay separate.
func TestUserTrafficCountersPerUser(t *testing.T) {
	m := newTrafficManager(t)

	upA, _ := m.UserTrafficCounters("c@test", true, false)
	upB, _ := m.UserTrafficCounters("d@test", true, false)
	if upA == upB {
		t.Fatal("two users share one counter")
	}
	upA.Add(1)
	if upB.Value() != 0 {
		t.Fatal("traffic of one user leaked into another")
	}
}

// If a counter is ever unregistered, the cache must not keep handing out the
// orphaned object.
func TestUserTrafficCountersInvalidated(t *testing.T) {
	m := newTrafficManager(t)

	up1, _ := m.UserTrafficCounters("e@test", true, false)
	common.Must(m.UnregisterCounter("user>>>e@test>>>traffic>>>uplink"))

	up2, _ := m.UserTrafficCounters("e@test", true, false)
	if up2 == up1 {
		t.Fatal("cache returned the unregistered counter")
	}

	up2.Add(5)
	live, err := m.GetOrRegisterCounter("user>>>e@test>>>traffic>>>uplink")
	common.Must(err)
	if live != up2 || live.Value() != 5 {
		t.Fatal("traffic is not counted on the live counter after re-registration")
	}
}

var _ stats.Manager = (*Manager)(nil)

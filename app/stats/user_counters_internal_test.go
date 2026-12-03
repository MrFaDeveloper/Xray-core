package stats

import (
	"context"
	"testing"
)

// The name parser must accept exactly the two user traffic directions.
func TestUserEmailFromCounterName(t *testing.T) {
	for _, tc := range []struct {
		name  string
		email string
		ok    bool
	}{
		{"user>>>x@y>>>traffic>>>uplink", "x@y", true},
		{"user>>>x@y>>>traffic>>>downlink", "x@y", true},
		{"user>>>>>>traffic>>>uplink", "", false},
		{"user>>>x@y>>>traffic>>>other", "", false},
		{"inbound>>>tag>>>traffic>>>uplink", "", false},
	} {
		email, ok := userEmailFromCounterName(tc.name)
		if ok != tc.ok || email != tc.email {
			t.Errorf("%q: got (%q,%v), want (%q,%v)", tc.name, email, ok, tc.email, tc.ok)
		}
	}
}

func TestUserCountersFollowCurrentPolicy(t *testing.T) {
	m, err := NewManager(context.Background(), &Config{})
	if err != nil {
		t.Fatal(err)
	}
	const email = "policy@test.invalid"
	if up, down := m.UserTrafficCounters(email, false, false); up != nil || down != nil {
		t.Fatal("counters returned for disabled directions")
	}
	if _, found := m.userCounters.Load(email); found {
		t.Fatal("empty pair retained for a user with accounting disabled")
	}
	up, _ := m.UserTrafficCounters(email, true, false)
	disabled, down := m.UserTrafficCounters(email, false, true)
	if disabled != nil || down == nil {
		t.Fatal("direction switch returned the wrong counters")
	}
	for _, policy := range [][2]bool{{true, true}, {false, true}, {true, false}, {false, false}, {true, true}} {
		u, d := m.UserTrafficCounters(email, policy[0], policy[1])
		if (u != nil) != policy[0] || (d != nil) != policy[1] {
			t.Fatalf("wrong directions for policy %v", policy)
		}
		if (u != nil && u != up) || (d != nil && d != down) {
			t.Fatalf("registry identity changed with policy %v", policy)
		}
	}
}

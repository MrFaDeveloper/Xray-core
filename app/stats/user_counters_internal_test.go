package stats

import "testing"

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

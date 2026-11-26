package stats

import (
	"context"
	"testing"
)

func TestCountryPresenceFollowsOpenStreams(t *testing.T) {
	m, err := NewManager(context.Background(), &Config{})
	if err != nil {
		t.Fatal(err)
	}
	r := m.CountryRouteUsers("MAX_COUNTRY_BE")
	if m.CountryRouteUsers("DIRECT") != nil || r.Open("monitor.example") != nil {
		t.Fatal("presence accepted a non-country route or a non-account identifier")
	}
	one, two := r.Open("43"), r.Open("43")
	for range 10 {
		if users := m.CountryRouteSnapshot()["MAX_COUNTRY_BE"]; len(users) != 1 || users[0] != 43 {
			t.Fatalf("open account snapshot: %v", users)
		}
	}
	one()
	if len(m.CountryRouteSnapshot()["MAX_COUNTRY_BE"]) != 1 {
		t.Fatal("closed one of two streams")
	}
	two()
	if users, ok := m.CountryRouteSnapshot()["MAX_COUNTRY_BE"]; !ok || len(users) != 0 {
		t.Fatalf("closed route snapshot: %v, present=%v", users, ok)
	}
}

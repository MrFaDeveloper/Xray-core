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

func TestNodeRouteTracksMultipleConnectionsAndBothPaths(t *testing.T) {
	m, err := NewManager(context.Background(), &Config{})
	if err != nil {
		t.Fatal(err)
	}
	d1 := m.OpenNodeRoute("direct", "42")
	d2 := m.OpenNodeRoute("direct", "42")
	b := m.OpenNodeRoute("bridge", "42")
	unknown := m.OpenNodeRoute("other", "43")
	if m.OpenNodeRoute("bridge", "service") != nil {
		t.Fatal("non-numeric service accepted")
	}
	if len(m.NodeRouteSnapshot()["direct"]) != 1 || len(m.NodeRouteSnapshot()["bridge"]) != 1 {
		t.Fatal("routes not counted")
	}
	d1()
	d1()
	if len(m.NodeRouteSnapshot()["direct"]) != 1 {
		t.Fatal("closed before last connection")
	}
	d2()
	b()
	unknown()
	for route, ids := range m.NodeRouteSnapshot() {
		if len(ids) != 0 {
			t.Fatalf("%s still open", route)
		}
	}
}

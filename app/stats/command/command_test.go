package command_test

import (
	"context"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/xtls/xray-core/app/stats"
	. "github.com/xtls/xray-core/app/stats/command"
	"github.com/xtls/xray-core/common"
)

func TestGetStats(t *testing.T) {
	m, err := stats.NewManager(context.Background(), &stats.Config{})
	common.Must(err)

	sc, err := m.RegisterCounter("test_counter")
	common.Must(err)

	sc.Set(1)

	s := NewStatsServer(m)

	testCases := []struct {
		name  string
		reset bool
		value int64
		err   bool
	}{
		{
			name: "counterNotExist",
			err:  true,
		},
		{
			name:  "test_counter",
			reset: true,
			value: 1,
		},
		{
			name:  "test_counter",
			value: 0,
		},
	}
	for _, tc := range testCases {
		resp, err := s.GetStats(context.Background(), &GetStatsRequest{
			Name:   tc.name,
			Reset_: tc.reset,
		})
		if tc.err {
			if err == nil {
				t.Error("nil error: ", tc.name)
			}
		} else {
			common.Must(err)
			if r := cmp.Diff(resp.Stat, &Stat{Name: tc.name, Value: tc.value}, cmpopts.IgnoreUnexported(Stat{})); r != "" {
				t.Error(r)
			}
		}
	}
}

func TestQueryStats(t *testing.T) {
	m, err := stats.NewManager(context.Background(), &stats.Config{})
	common.Must(err)

	sc1, err := m.RegisterCounter("test_counter")
	common.Must(err)
	sc1.Set(1)

	sc2, err := m.RegisterCounter("test_counter_2")
	common.Must(err)
	sc2.Set(2)

	sc3, err := m.RegisterCounter("test_counter_3")
	common.Must(err)
	sc3.Set(3)

	s := NewStatsServer(m)
	resp, err := s.QueryStats(context.Background(), &QueryStatsRequest{
		Pattern: "counter_",
	})
	common.Must(err)
	if r := cmp.Diff(resp.Stat, []*Stat{
		{Name: "test_counter_2", Value: 2},
		{Name: "test_counter_3", Value: 3},
	}, cmpopts.SortSlices(func(s1, s2 *Stat) bool { return s1.Name < s2.Name }),
		cmpopts.IgnoreUnexported(Stat{})); r != "" {
		t.Error(r)
	}
}

func TestQueryRouteBytesPreservesTrafficAcrossOrdinaryResets(t *testing.T) {
	ctx := context.Background()
	manager, err := stats.NewManager(ctx, &stats.Config{})
	common.Must(err)
	const route = "outbound>>>MAX_COUNTRY_AU>>>traffic>>>uplink"
	traffic, err := manager.GetOrRegisterCounter(route)
	common.Must(err)
	unrelated, err := manager.RegisterCounter("outbound>>>DIRECT>>>traffic>>>uplink")
	common.Must(err)
	unrelated.Add(900)
	s := NewStatsServer(manager)
	traffic.Add(1400)
	first, err := s.GetStats(ctx, &GetStatsRequest{Name: route, Reset_: true})
	common.Must(err)
	traffic.Add(120)
	second, err := s.QueryStats(ctx, &QueryStatsRequest{Pattern: "outbound>>>", Reset_: true})
	common.Must(err)
	traffic.Add(580)
	total, err := s.QueryStats(ctx, &QueryStatsRequest{Pattern: "routebytes>>>"})
	common.Must(err)
	if got := first.Stat.Value; got != 1400 {
		t.Errorf("legacy read returned %d, want 1400", got)
	}
	if len(second.Stat) != 2 {
		t.Fatalf("legacy query returned %d stats, want 2", len(second.Stat))
	}
	if len(total.Stat) != 1 || total.Stat[0].Name != route || total.Stat[0].Value != 2100 {
		t.Fatalf("unexpected cumulative traffic: %v", total.Stat)
	}
	if _, err := s.QueryStats(ctx, &QueryStatsRequest{Pattern: "routebytes>>>", Reset_: true}); err == nil {
		t.Fatal("the route total query accepted a reset")
	}
	if got := traffic.Value(); got != 580 {
		t.Errorf("legacy counter changed after reading totals: %d", got)
	}
}

func TestNodePresenceReturnsOnlyAccountIDsAndIsReadOnly(t *testing.T) {
	manager, err := stats.NewManager(context.Background(), &stats.Config{})
	common.Must(err)
	closeDirect := manager.OpenNodeRoute("direct", "123")
	closeBridge := manager.OpenNodeRoute("bridge", "123")
	defer closeDirect()
	defer closeBridge()
	server := NewStatsServer(manager)
	response, err := server.QueryStats(context.Background(), &QueryStatsRequest{Pattern: "nodepresence>>>"})
	common.Must(err)
	seen := map[string]map[int64]bool{}
	for _, stat := range response.Stat {
		if seen[stat.Name] == nil {
			seen[stat.Name] = make(map[int64]bool)
		}
		seen[stat.Name][stat.Value] = true
	}
	if !seen["nodepresence>>>"][1] || !seen["nodepresence>>>direct"][123] || !seen["nodepresence>>>bridge"][123] || !seen["nodepresence>>>unknown"][0] {
		t.Fatalf("incomplete node snapshot: %v", seen)
	}
	if _, err := server.QueryStats(context.Background(), &QueryStatsRequest{Pattern: "nodepresence>>>", Reset_: true}); err == nil {
		t.Fatal("node presence must not be reset")
	}
}

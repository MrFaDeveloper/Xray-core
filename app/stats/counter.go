package stats

import (
	"strings"
	"sync"
	"sync/atomic"
)

// Counter is an implementation of stats.Counter.
type Counter struct {
	value      int64
	routeCarry *routeCarry
}

type routeCarry struct {
	sync.Mutex
	bytes int64
}

func newCounter(name string) *Counter {
	counter := new(Counter)
	if tail, outbound := strings.CutPrefix(name, "outbound>>>"); outbound {
		tag, direction, traffic := strings.Cut(tail, ">>>traffic>>>")
		if traffic && (direction == "uplink" || direction == "downlink") && isCountryRouteTag(tag) {
			counter.routeCarry = new(routeCarry)
		}
	}
	return counter
}

func isCountryRouteTag(tag string) bool {
	if tag == "WARP_GB" {
		return true
	}
	code, matched := strings.CutPrefix(tag, "MAX_COUNTRY_")
	if !matched {
		code, matched = strings.CutPrefix(tag, "MAX_PSIPHON_")
	}
	return matched && len(code) == 2 && code[0] >= 'A' && code[0] <= 'Z' && code[1] >= 'A' && code[1] <= 'Z'
}

// Value implements stats.Counter.
func (c *Counter) Value() int64 {
	return atomic.LoadInt64(&c.value)
}

// Set implements stats.Counter.
func (c *Counter) Set(newValue int64) int64 {
	if c.routeCarry == nil {
		return atomic.SwapInt64(&c.value, newValue)
	}
	c.routeCarry.Lock()
	defer c.routeCarry.Unlock()
	old := atomic.SwapInt64(&c.value, newValue)
	c.routeCarry.bytes += old - newValue
	return old
}

// RouteTotal reports all bytes added since registration, including bytes cleared
// by ordinary StatsService queries. The traffic path still uses a single atomic Add.
func (c *Counter) RouteTotal() (int64, bool) {
	if c.routeCarry == nil {
		return 0, false
	}
	c.routeCarry.Lock()
	defer c.routeCarry.Unlock()
	return c.routeCarry.bytes + c.Value(), true
}

// Add implements stats.Counter.
func (c *Counter) Add(delta int64) int64 {
	return atomic.AddInt64(&c.value, delta)
}

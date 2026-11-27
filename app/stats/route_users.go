package stats

import (
	"strconv"
	"sync"
)

// RouteUsers accounts for the lifetime of the logical user streams on a country outbound.
type RouteUsers struct {
	manager *Manager
	tag     string
}

func (m *Manager) CountryRouteUsers(tag string) *RouteUsers {
	if !isCountryRouteTag(tag) {
		return nil
	}
	m.routeMu.Lock()
	defer m.routeMu.Unlock()
	if m.routeUsers == nil {
		m.routeUsers = make(map[string]map[int64]int)
	}
	if m.routeUsers[tag] == nil {
		m.routeUsers[tag] = make(map[int64]int)
	}
	return &RouteUsers{manager: m, tag: tag}
}

// Open returns a close callback owned by the outbound stream. The callback is invoked once.
func (r *RouteUsers) Open(account string) func() {
	id, err := strconv.ParseInt(account, 10, 64)
	if err != nil || id <= 0 {
		return nil
	}
	m, tag := r.manager, r.tag
	m.routeMu.Lock()
	m.routeUsers[tag][id]++
	m.routeMu.Unlock()
	return func() {
		m.routeMu.Lock()
		defer m.routeMu.Unlock()
		users := m.routeUsers[tag]
		if users[id] <= 1 {
			delete(users, id)
		} else {
			users[id]--
		}
	}
}

// CountryRouteSnapshot takes one coherent snapshot of all registered outbounds, including empty ones.
func (m *Manager) CountryRouteSnapshot() map[string][]int64 {
	m.routeMu.Lock()
	defer m.routeMu.Unlock()
	snapshot := make(map[string][]int64, len(m.routeUsers))
	for tag, users := range m.routeUsers {
		accounts := make([]int64, 0, len(users))
		for id := range users {
			accounts = append(accounts, id)
		}
		snapshot[tag] = accounts
	}
	return snapshot
}

// OpenNodeRoute counts one authenticated logical connection until its context closes.
func (m *Manager) OpenNodeRoute(route, account string) func() {
	id, err := strconv.ParseInt(account, 10, 64)
	if err != nil || id <= 0 {
		return nil
	}
	if route != "direct" && route != "bridge" {
		route = "unknown"
	}
	m.routeMu.Lock()
	if m.nodeRouteUsers == nil {
		m.nodeRouteUsers = make(map[string]map[int64]int)
	}
	if m.nodeRouteUsers[route] == nil {
		m.nodeRouteUsers[route] = make(map[int64]int)
	}
	m.nodeRouteUsers[route][id]++
	m.routeMu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			m.routeMu.Lock()
			defer m.routeMu.Unlock()
			users := m.nodeRouteUsers[route]
			if users[id] <= 1 {
				delete(users, id)
			} else {
				users[id]--
			}
		})
	}
}

// NodeRouteSnapshot returns account IDs only, including empty and unknown routes.
func (m *Manager) NodeRouteSnapshot() map[string][]int64 {
	m.routeMu.Lock()
	defer m.routeMu.Unlock()
	result := map[string][]int64{"direct": {}, "bridge": {}, "unknown": {}}
	for route, users := range m.nodeRouteUsers {
		for id := range users {
			result[route] = append(result[route], id)
		}
	}
	return result
}

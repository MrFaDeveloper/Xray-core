package stats

import (
	"context"
	"strings"
	"sync"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/features/stats"
)

// Manager is an implementation of stats.Manager.
type Manager struct {
	access         sync.RWMutex
	counters       map[string]*Counter
	onlineMaps     map[string]*OnlineMap
	channels       map[string]*Channel
	running        bool
	routeMu        sync.Mutex
	routeUsers     map[string]map[int64]int
	nodeRouteUsers map[string]map[int64]int

	// userCounters caches the pair of traffic counters of one user so the
	// connection path does not build two names and take the registry write
	// lock every time. Entries are immutable once stored.
	userCounters sync.Map // email -> *userTrafficCounters
}

// userTrafficCounters is published as a whole and never mutated afterwards,
// so readers need no lock of their own.
type userTrafficCounters struct {
	up   stats.Counter
	down stats.Counter
}

// NewManager creates an instance of Statistics Manager.
func NewManager(ctx context.Context, config *Config) (*Manager, error) {
	m := &Manager{
		counters:   make(map[string]*Counter),
		onlineMaps: make(map[string]*OnlineMap),
		channels:   make(map[string]*Channel),
	}

	return m, nil
}

// Type implements common.HasType.
func (*Manager) Type() interface{} {
	return stats.ManagerType()
}

// RegisterCounter implements stats.Manager.
func (m *Manager) RegisterCounter(name string) (stats.Counter, error) {
	m.access.Lock()
	defer m.access.Unlock()

	if _, found := m.counters[name]; found {
		return nil, errors.New("Counter ", name, " already registered.")
	}
	errors.LogDebug(context.Background(), "create new counter ", name)
	c := newCounter(name)
	m.counters[name] = c
	return c, nil
}

// GetOrRegisterCounter implements stats.Manager.
func (m *Manager) GetOrRegisterCounter(name string) (stats.Counter, error) {
	m.access.Lock()
	defer m.access.Unlock()

	return m.getOrRegisterLocked(name), nil
}

// getOrRegisterLocked returns the counter with the given name, creating it if
// needed. The caller must hold m.access.
func (m *Manager) getOrRegisterLocked(name string) *Counter {
	if c, found := m.counters[name]; found {
		return c
	}
	errors.LogDebug(context.Background(), "create new counter ", name)
	c := newCounter(name)
	m.counters[name] = c
	return c
}

// selectDirections returns only the counters enabled by this connection's policy.
func (t userTrafficCounters) selectDirections(wantUp, wantDown bool) (up, down stats.Counter, ready bool) {
	if wantUp {
		up = t.up
	}
	if wantDown {
		down = t.down
	}
	return up, down, (!wantUp || up != nil) && (!wantDown || down != nil)
}

// UserTrafficCounters shares the registry's counters between connections. A
// policy change takes effect on the next lookup, including on a cache hit.
func (m *Manager) UserTrafficCounters(email string, wantUp, wantDown bool) (stats.Counter, stats.Counter) {
	if !wantUp && !wantDown {
		return nil, nil
	}
	if v, ok := m.userCounters.Load(email); ok {
		if up, down, ready := v.(*userTrafficCounters).selectDirections(wantUp, wantDown); ready {
			return up, down
		}
	}

	m.access.Lock()
	defer m.access.Unlock()
	var pair userTrafficCounters
	if v, ok := m.userCounters.Load(email); ok {
		pair = *v.(*userTrafficCounters)
		if up, down, ready := pair.selectDirections(wantUp, wantDown); ready {
			return up, down
		}
	}
	if wantUp && pair.up == nil {
		pair.up = m.getOrRegisterLocked("user>>>" + email + ">>>traffic>>>uplink")
	}
	if wantDown && pair.down == nil {
		pair.down = m.getOrRegisterLocked("user>>>" + email + ">>>traffic>>>downlink")
	}
	m.userCounters.Store(email, &pair)
	up, down, _ := pair.selectDirections(wantUp, wantDown)
	return up, down
}

// UnregisterCounter implements stats.Manager.
func (m *Manager) UnregisterCounter(name string) error {
	m.access.Lock()
	defer m.access.Unlock()

	if _, found := m.counters[name]; found {
		errors.LogDebug(context.Background(), "remove counter ", name)
		delete(m.counters, name)
		if email, ok := userEmailFromCounterName(name); ok {
			m.userCounters.Delete(email)
		}
	}
	return nil
}

// userEmailFromCounterName extracts the email from a user traffic counter name.
func userEmailFromCounterName(name string) (string, bool) {
	tail, ok := strings.CutPrefix(name, "user>>>")
	if !ok {
		return "", false
	}
	email, ok := strings.CutSuffix(tail, ">>>traffic>>>uplink")
	if !ok {
		email, ok = strings.CutSuffix(tail, ">>>traffic>>>downlink")
	}
	if !ok || email == "" {
		return "", false
	}
	return email, true
}

// GetCounter implements stats.Manager.
func (m *Manager) GetCounter(name string) stats.Counter {
	m.access.RLock()
	defer m.access.RUnlock()

	if c, found := m.counters[name]; found {
		return c
	}
	return nil
}

// VisitCounters calls visitor function on all managed counters.
func (m *Manager) VisitCounters(visitor func(string, stats.Counter) bool) {
	m.access.RLock()
	defer m.access.RUnlock()

	for name, c := range m.counters {
		if !visitor(name, c) {
			break
		}
	}
}

// RegisterOnlineMap implements stats.Manager.
func (m *Manager) RegisterOnlineMap(name string) (stats.OnlineMap, error) {
	m.access.Lock()
	defer m.access.Unlock()

	if _, found := m.onlineMaps[name]; found {
		return nil, errors.New("OnlineMap ", name, " already registered.")
	}
	errors.LogDebug(context.Background(), "create new OnlineMap ", name)
	om := NewOnlineMap()
	m.onlineMaps[name] = om
	return om, nil
}

// GetOrRegisterOnlineMap implements stats.Manager.
func (m *Manager) GetOrRegisterOnlineMap(name string) (stats.OnlineMap, error) {
	m.access.Lock()
	defer m.access.Unlock()

	if om, found := m.onlineMaps[name]; found {
		return om, nil
	}
	errors.LogDebug(context.Background(), "create new OnlineMap ", name)
	om := NewOnlineMap()
	m.onlineMaps[name] = om
	return om, nil
}

// UnregisterOnlineMap implements stats.Manager.
func (m *Manager) UnregisterOnlineMap(name string) error {
	m.access.Lock()
	defer m.access.Unlock()

	if _, found := m.onlineMaps[name]; found {
		errors.LogDebug(context.Background(), "remove OnlineMap ", name)
		delete(m.onlineMaps, name)
	}
	return nil
}

// GetOnlineMap implements stats.Manager.
func (m *Manager) GetOnlineMap(name string) stats.OnlineMap {
	m.access.RLock()
	defer m.access.RUnlock()

	if om, found := m.onlineMaps[name]; found {
		return om
	}
	return nil
}

// VisitOnlineMaps calls visitor function on all managed online maps.
// The visitor runs under a read lock; it must not call RegisterOnlineMap or UnregisterOnlineMap (would deadlock).
func (m *Manager) VisitOnlineMaps(visitor func(string, stats.OnlineMap) bool) {
	m.access.RLock()
	defer m.access.RUnlock()
	for name, om := range m.onlineMaps {
		if !visitor(name, om) {
			break
		}
	}
}

// RegisterChannel implements stats.Manager.
func (m *Manager) RegisterChannel(name string) (stats.Channel, error) {
	m.access.Lock()
	defer m.access.Unlock()

	if _, found := m.channels[name]; found {
		return nil, errors.New("Channel ", name, " already registered.")
	}
	errors.LogDebug(context.Background(), "create new channel ", name)
	c := NewChannel(&ChannelConfig{BufferSize: 64, Blocking: false})
	m.channels[name] = c
	if m.running {
		return c, c.Start()
	}
	return c, nil
}

// GetOrRegisterChannel implements stats.Manager.
func (m *Manager) GetOrRegisterChannel(name string) (stats.Channel, error) {
	m.access.Lock()
	defer m.access.Unlock()

	if c, found := m.channels[name]; found {
		return c, nil
	}
	errors.LogDebug(context.Background(), "create new channel ", name)
	c := NewChannel(&ChannelConfig{BufferSize: 64, Blocking: false})
	if m.running {
		// Start before publishing so no goroutine can observe an unstarted channel.
		if err := c.Start(); err != nil {
			return nil, err
		}
	}
	m.channels[name] = c
	return c, nil
}

// UnregisterChannel implements stats.Manager.
func (m *Manager) UnregisterChannel(name string) error {
	m.access.Lock()
	defer m.access.Unlock()

	if c, found := m.channels[name]; found {
		errors.LogDebug(context.Background(), "remove channel ", name)
		delete(m.channels, name)
		return c.Close()
	}
	return nil
}

// GetChannel implements stats.Manager.
func (m *Manager) GetChannel(name string) stats.Channel {
	m.access.RLock()
	defer m.access.RUnlock()

	if c, found := m.channels[name]; found {
		return c
	}
	return nil
}

// GetAllOnlineUsers implements stats.Manager.
func (m *Manager) GetAllOnlineUsers() []string {
	m.access.RLock()
	defer m.access.RUnlock()

	usersOnline := make([]string, 0, len(m.onlineMaps))
	for user, om := range m.onlineMaps {
		if om.Count() > 0 {
			usersOnline = append(usersOnline, user)
		}
	}

	return usersOnline
}

// Start implements common.Runnable.
func (m *Manager) Start() error {
	m.access.Lock()
	defer m.access.Unlock()
	m.running = true
	errs := []error{}
	for _, channel := range m.channels {
		if err := channel.Start(); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) != 0 {
		return errors.Combine(errs...)
	}
	return nil
}

// Close implement common.Closable.
func (m *Manager) Close() error {
	m.access.Lock()
	defer m.access.Unlock()
	m.running = false
	for name := range m.onlineMaps {
		errors.LogDebug(context.Background(), "remove OnlineMap ", name)
		delete(m.onlineMaps, name)
	}
	errs := []error{}
	for name, channel := range m.channels {
		errors.LogDebug(context.Background(), "remove channel ", name)
		delete(m.channels, name)
		if err := channel.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) != 0 {
		return errors.Combine(errs...)
	}
	return nil
}

func init() {
	common.Must(common.RegisterConfig((*Config)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		return NewManager(ctx, config.(*Config))
	}))
}

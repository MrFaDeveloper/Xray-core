package splithttp

import "sync"

// routeState keeps the routes of currently open HTTP legs of one XHTTP session.
// Subscribers run under the lock and must not call back into routeState.
type routeState struct {
	sync.Mutex
	count     map[string]int
	listeners map[uint64]func(string, bool)
	next      uint64
}

func (s *routeState) acquire(route string) func() {
	if route != "direct" && route != "bridge" {
		route = "unknown"
	}
	s.Lock()
	if s.count == nil {
		s.count = make(map[string]int)
	}
	s.count[route]++
	if s.count[route] == 1 {
		for _, listener := range s.listeners {
			listener(route, true)
		}
	}
	s.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			s.Lock()
			defer s.Unlock()
			s.count[route]--
			if s.count[route] == 0 {
				delete(s.count, route)
				for _, listener := range s.listeners {
					listener(route, false)
				}
			}
		})
	}
}

func (s *routeState) subscribe(listener func(string, bool)) func() {
	s.Lock()
	if s.listeners == nil {
		s.listeners = make(map[uint64]func(string, bool))
	}
	s.next++
	id := s.next
	s.listeners[id] = listener
	for route := range s.count {
		listener(route, true)
	}
	s.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			s.Lock()
			defer s.Unlock()
			delete(s.listeners, id)
			for route := range s.count {
				listener(route, false)
			}
		})
	}
}

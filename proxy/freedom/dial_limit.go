package freedom

import (
	"sync"

	"github.com/xtls/xray-core/common/platform"
	"github.com/xtls/xray-core/common/session"
)

// maxPendingDialsPerUser bounds how many outbound connections one user may
// have in the middle of being dialed at the same time (0 disables the limit).
//
// Only dials that have not completed yet are counted, so established
// connections and normal browsing (a few dozen parallel handshakes) are never
// affected. In production one account kept firing new connections at
// destinations that did not answer: ~20,000 dials sat in SYN-SENT for up to
// 16 s each (plus retries), every one pinning its inbound stream and buffers,
// the server grew to 2.4 GB and was OOM-killed every 2-3 minutes, and the
// SYN flood got the host's own outbound traffic throttled by the provider.
// Requests over the limit fail at once instead of queueing up.
var maxPendingDialsPerUser = platform.NewEnvFlag("xray.freedom.maxpendingdials").GetValueAsInt(128)

var pendingDials = newDialLimiter(maxPendingDialsPerUser)

type dialLimiter struct {
	mu      sync.Mutex
	limit   int
	pending map[string]int
}

func newDialLimiter(limit int) *dialLimiter {
	return &dialLimiter{limit: limit, pending: make(map[string]int)}
}

// acquire reserves a dial slot for key; it reports false when key already
// has limit dials in flight. release must be called once for every true.
func (l *dialLimiter) acquire(key string) bool {
	if l.limit <= 0 {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pending[key] >= l.limit {
		return false
	}
	l.pending[key]++
	return true
}

func (l *dialLimiter) release(key string) {
	if l.limit <= 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if n := l.pending[key] - 1; n > 0 {
		l.pending[key] = n
	} else {
		delete(l.pending, key)
	}
}

// dialLimitKey identifies who a dial is made for: the authenticated user, or
// the client address for inbounds without users.
func dialLimitKey(inbound *session.Inbound) string {
	if inbound == nil {
		return ""
	}
	if inbound.User != nil && inbound.User.Email != "" {
		return "u:" + inbound.User.Email
	}
	if inbound.Source.IsValid() {
		return "a:" + inbound.Source.Address.String()
	}
	return ""
}

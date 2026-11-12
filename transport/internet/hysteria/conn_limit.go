package hysteria

import (
	"sync"

	"github.com/apernet/quic-go"
	"github.com/xtls/xray-core/common/platform"
)

// maxConnsPerUser bounds how many QUIC connections one authenticated user
// may keep open at the same time (0 disables the limit).
//
// A regular Hysteria client multiplexes everything over a single QUIC
// connection, plus a short overlap while it reconnects. In production a
// single account (a router / misbehaving client) kept ~2,100 connections
// with ~9,000 proxied streams open; the server grew to 2.2 GB and was
// OOM-killed every few minutes, dropping every other user on the node.
// When a user goes over the limit the user's oldest connections are closed,
// so legitimate reconnects (the newest connection) always win.
var maxConnsPerUser = platform.NewEnvFlag("xray.hy.maxconnsperuser").GetValueAsInt(64)

type connCloser interface {
	CloseWithError(quic.ApplicationErrorCode, string) error
}

type userConnLimiter struct {
	mu    sync.Mutex
	limit int
	conns map[string][]connCloser // per user, oldest first
}

func newUserConnLimiter(limit int) *userConnLimiter {
	return &userConnLimiter{limit: limit, conns: make(map[string][]connCloser)}
}

// add registers c for user and returns the connections to evict.
func (l *userConnLimiter) add(user string, c connCloser) []connCloser {
	if l == nil || l.limit <= 0 || user == "" {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	list := append(l.conns[user], c)
	var evict []connCloser
	if over := len(list) - l.limit; over > 0 {
		evict = append(evict, list[:over]...)
		list = append([]connCloser(nil), list[over:]...)
	}
	l.conns[user] = list
	return evict
}

func (l *userConnLimiter) remove(user string, c connCloser) {
	if l == nil || l.limit <= 0 || user == "" {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	list := l.conns[user]
	for i, x := range list {
		if x == c {
			list = append(list[:i], list[i+1:]...)
			break
		}
	}
	if len(list) == 0 {
		delete(l.conns, user)
	} else {
		l.conns[user] = list
	}
}

func (l *userConnLimiter) count(user string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.conns[user])
}

func evictConns(conns []connCloser) {
	for _, c := range conns {
		_ = c.CloseWithError(closeErrCodeOK, "too many connections")
	}
}

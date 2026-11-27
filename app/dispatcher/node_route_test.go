package dispatcher

import (
	"context"
	"net"
	"testing"
	"time"

	appstats "github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/common/session"
)

type routeConn struct {
	net.Conn
	callback func(string, bool)
	stopped  chan struct{}
}

func (c *routeConn) SubscribeRoute(fn func(string, bool)) func() {
	c.callback = fn
	fn("direct", true)
	return func() { fn("bridge", false); close(c.stopped) }
}

func TestNodeRouteTracksChangingXHTTPPathsUntilClose(t *testing.T) {
	m, err := appstats.NewManager(context.Background(), &appstats.Config{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &routeConn{stopped: make(chan struct{})}
	trackNodeRoute(ctx, m, "42", &session.Inbound{Conn: c})
	c.callback("bridge", true)
	if len(m.NodeRouteSnapshot()["direct"]) != 1 || len(m.NodeRouteSnapshot()["bridge"]) != 1 {
		t.Fatal("both routes required")
	}
	c.callback("direct", false)
	if len(m.NodeRouteSnapshot()["direct"]) != 0 || len(m.NodeRouteSnapshot()["bridge"]) != 1 {
		t.Fatal("route closure not recorded")
	}
	cancel()
	select {
	case <-c.stopped:
	case <-time.After(time.Second):
		t.Fatal("unsubscribe timed out")
	}
	if len(m.NodeRouteSnapshot()["bridge"]) != 0 {
		t.Fatal("closed stream still counted")
	}
}

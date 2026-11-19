package splithttp

import (
	"net"
	"sync"
	"time"
)

// writeCoalescingConn группирует мелкие записи верхнего уровня (кадры HTTP/2)
// до отдачи в TLS-соединение: несколько кадов оказываются в одной TLS-записи,
// как у браузеров, которые буферизуют начальный набор кадров HTTP/2. Буфер
// сбрасывается при заполнении, по истечении задержки, перед чтением из
// соединения и при закрытии. Крупные записи идут напрямую без буфера.
type writeCoalescingConn struct {
	net.Conn
	maxBytes int
	maxDelay time.Duration

	mu       sync.Mutex
	buf      []byte
	flushErr error
	timer    *time.Timer
}

func newWriteCoalescingConn(conn net.Conn, maxBytes int, maxDelay time.Duration) *writeCoalescingConn {
	return &writeCoalescingConn{
		Conn:     conn,
		maxBytes: maxBytes,
		maxDelay: maxDelay,
		buf:      make([]byte, 0, maxBytes),
	}
}

func (c *writeCoalescingConn) Write(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.flushErr != nil {
		return 0, c.flushErr
	}
	if len(c.buf) > 0 && len(c.buf)+len(b) > c.maxBytes {
		if err := c.flushLocked(); err != nil {
			return 0, err
		}
	}
	if len(b) >= c.maxBytes {
		return c.Conn.Write(b)
	}
	c.buf = append(c.buf, b...)
	if len(c.buf) >= c.maxBytes {
		if err := c.flushLocked(); err != nil {
			return 0, err
		}
		return len(b), nil
	}
	if c.timer == nil {
		c.timer = time.AfterFunc(c.maxDelay, c.flushOnTimer)
	}
	return len(b), nil
}

func (c *writeCoalescingConn) flushOnTimer() {
	c.mu.Lock()
	defer c.mu.Unlock()
	_ = c.flushLocked()
}

func (c *writeCoalescingConn) flushLocked() error {
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
	if len(c.buf) == 0 {
		return nil
	}
	_, err := c.Conn.Write(c.buf)
	c.buf = c.buf[:0]
	if err != nil && c.flushErr == nil {
		c.flushErr = err
	}
	return err
}

func (c *writeCoalescingConn) Read(b []byte) (int, error) {
	c.mu.Lock()
	err := c.flushLocked()
	c.mu.Unlock()
	if err != nil {
		return 0, err
	}
	return c.Conn.Read(b)
}

func (c *writeCoalescingConn) Close() error {
	c.mu.Lock()
	err := c.flushLocked()
	c.mu.Unlock()
	if err != nil {
		_ = c.Conn.Close()
		return err
	}
	return c.Conn.Close()
}

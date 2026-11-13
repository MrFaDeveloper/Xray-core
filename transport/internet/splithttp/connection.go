package splithttp

import (
	"io"
	"net"
	"time"

	"github.com/xtls/xray-core/common/buf"
)

type splitConn struct {
	writer     io.WriteCloser
	reader     io.ReadCloser
	remoteAddr net.Addr
	localAddr  net.Addr
	onClose    func()

	readState buf.BatchReadState
}

func (c *splitConn) Write(b []byte) (int, error) {
	return c.writer.Write(b)
}

// WriteMultiBuffer lets the server side hand a whole MultiBuffer to the HTTP
// response at once (one Write + one Flush) instead of one Buffer at a time.
func (c *splitConn) WriteMultiBuffer(mb buf.MultiBuffer) error {
	if w, ok := c.writer.(buf.Writer); ok {
		return w.WriteMultiBuffer(mb)
	}
	mb, err := buf.WriteMultiBuffer(c.writer, mb)
	buf.ReleaseMulti(mb)
	return err
}

func (*splitConn) PrefersBatchWrites() {}

// ReadMultiBuffer reads adaptively: one 8 KiB Buffer while idle, up to
// 64 KiB per call during bulk uploads, so they are forwarded to the target
// with one writev per batch.
func (c *splitConn) ReadMultiBuffer() (buf.MultiBuffer, error) {
	if queue, ok := c.reader.(*uploadQueue); ok {
		if mb, err, handled := queue.readMultiBuffer(); handled {
			return mb, err
		}
	}
	return c.readState.ReadMultiBuffer(c.reader)
}

func (*splitConn) PrefersBatchReads() {}

func (c *splitConn) Read(b []byte) (int, error) {
	return c.reader.Read(b)
}

func (c *splitConn) Close() error {
	if c.onClose != nil {
		c.onClose()
	}

	err := c.writer.Close()
	err2 := c.reader.Close()
	if err != nil {
		return err
	}

	if err2 != nil {
		return err
	}

	return nil
}

func (c *splitConn) LocalAddr() net.Addr {
	return c.localAddr
}

func (c *splitConn) RemoteAddr() net.Addr {
	return c.remoteAddr
}

func (c *splitConn) SetDeadline(t time.Time) error {
	// TODO cannot do anything useful
	return nil
}

func (c *splitConn) SetReadDeadline(t time.Time) error {
	// TODO cannot do anything useful
	return nil
}

func (c *splitConn) SetWriteDeadline(t time.Time) error {
	// TODO cannot do anything useful
	return nil
}

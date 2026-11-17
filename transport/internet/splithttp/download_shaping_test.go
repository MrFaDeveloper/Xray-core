package splithttp

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/signal/done"
)

type shapeWriter struct {
	mu                           sync.Mutex
	data                         bytes.Buffer
	writes, flushes, afterReturn int
	returned, short              bool
	err                          error
}

func (*shapeWriter) Header() http.Header { return make(http.Header) }
func (*shapeWriter) WriteHeader(int)     {}
func (w *shapeWriter) Write(data []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.returned {
		w.afterReturn++
	}
	w.writes++
	if w.err != nil {
		return 0, w.err
	}
	if w.short {
		data = data[:len(data)-1]
	}
	return w.data.Write(data)
}
func (w *shapeWriter) Flush() { w.mu.Lock(); defer w.mu.Unlock(); w.flushes++ }
func (w *shapeWriter) snapshot() ([]byte, int, int, int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return bytes.Clone(w.data.Bytes()), w.writes, w.flushes, w.afterReturn
}
func shapedConnection(delay int) (*httpServerConn, *shapeWriter) {
	w := new(shapeWriter)
	c := &httpServerConn{Instance: done.New(), ResponseWriter: w,
		shaping: &downloadShapeState{config: downloadShape{ChunkBytes: 16384, MaxDelayMs: delay}}}
	return c, w
}

func TestDownloadShapeDefaultFlushPath(t *testing.T) {
	w := new(shapeWriter)
	c := &httpServerConn{Instance: done.New(), ResponseWriter: w}
	for range 3 {
		if _, err := c.Write([]byte("original")); err != nil {
			t.Fatal(err)
		}
	}
	data, writes, flushes, _ := w.snapshot()
	if string(data) != "originaloriginaloriginal" || writes != 3 || flushes != 3 {
		t.Fatalf("stock path changed: %q %d %d", data, writes, flushes)
	}
	c.Close()
}

func TestDownloadShapeBulkAndTailStayByteExact(t *testing.T) {
	c, w := shapedConnection(25)
	defer c.Close()
	payload := bytes.Repeat([]byte{0, 1, 2, 3, 255}, 16384)
	if err := c.WriteMultiBuffer(buf.MergeBytes(nil, payload)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write([]byte("tail")); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	data, _, _, _ := w.snapshot()
	if !bytes.Equal(data, append(bytes.Clone(payload), []byte("tail")...)) {
		t.Fatal("changed stream")
	}
	if _, err := c.Write([]byte("after")); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("write after Close: %v", err)
	}
}

func TestDownloadShapeTimerCombinesSmallWrites(t *testing.T) {
	c, w := shapedConnection(25)
	defer c.Close()
	// Keep setup in one critical section: a loaded/race-instrumented runner
	// may legitimately spend more than the configured delay between Write calls.
	c.Lock()
	var writeErr error
	for range 20 {
		if _, writeErr = c.writeShapedLocked([]byte("small")); writeErr != nil {
			break
		}
	}
	initial, _, _, _ := w.snapshot()
	c.Unlock()
	if writeErr != nil {
		t.Fatal(writeErr)
	}
	if len(initial) != 0 {
		t.Fatal("flushed before timer")
	}
	deadline := time.Now().Add(time.Second)
	for {
		// Observe Write+Flush together, not the valid instant between them.
		c.Lock()
		data, writes, flushes, _ := w.snapshot()
		c.Unlock()
		if len(data) > 0 {
			if string(data) != string(bytes.Repeat([]byte("small"), 20)) || writes != 1 || flushes != 1 {
				t.Fatal("timer did not coalesce")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timer never flushed")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestDownloadShapeCancellationAndCloseNeverWriteAfterReturn(t *testing.T) {
	for _, abort := range []bool{false, true} {
		for range 100 {
			c, w := shapedConnection(1)
			if _, err := c.Write([]byte("pending")); err != nil {
				t.Fatal(err)
			}
			if abort {
				c.abort()
			} else if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			w.mu.Lock()
			w.returned = true
			w.mu.Unlock()
			c.Close()
			time.Sleep(2 * time.Millisecond)
			if _, _, _, after := w.snapshot(); after != 0 {
				t.Fatal("ResponseWriter used after return")
			}
		}
	}
}

func TestDownloadShapeAbortDiscardsUnsentBytes(t *testing.T) {
	c, w := shapedConnection(25)
	// No timer is running: cancellation must discard bytes still in the buffer,
	// independently of whether a prior timer legitimately fired before abort.
	c.shaping.pending = []byte("unsent")
	c.abort()
	if data, _, _, _ := w.snapshot(); len(data) != 0 {
		t.Fatal("abort flushed unsent bytes")
	}
	c.Close()
}

func TestDownloadShapeShortWriteAndAsyncErrorCloseConnection(t *testing.T) {
	c, w := shapedConnection(1)
	w.short = true
	if _, err := c.Write(make([]byte, 16384)); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short write: %v", err)
	}
	if !c.Done() {
		t.Fatal("short write did not close stream")
	}
	c.Close()
	c, w = shapedConnection(1)
	w.err = io.ErrUnexpectedEOF
	if _, err := c.Write([]byte("pending")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-c.Wait():
	case <-time.After(time.Second):
		t.Fatal("async failure did not close")
	}
	if err := c.Close(); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("lost async failure: %v", err)
	}
}

func TestDownloadShapePortSelectionAndReload(t *testing.T) {
	t.Setenv("XRAY_XHTTP_SHAPING_POLICY", "")
	if p, err := newDownloadShapePolicy(10004); p != nil || err != nil {
		t.Fatal("unset policy not stock")
	}
	path := filepath.Join(t.TempDir(), "policy.json")
	t.Setenv("XRAY_XHTTP_SHAPING_POLICY", path)
	if _, err := newDownloadShapePolicy(10004); err == nil {
		t.Fatal("missing explicit policy accepted")
	}
	write := func(raw string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(`{"schema":1,"listeners":{"10004":{"chunkBytes":16384,"maxDelayMs":2}}}`)
	p, err := newDownloadShapePolicy(10004)
	if err != nil {
		t.Fatal(err)
	}
	old, err := p.current()
	if err != nil || old.MaxDelayMs != 2 {
		t.Fatal("initial policy")
	}
	cdn, err := newDownloadShapePolicy(10002)
	if err != nil {
		t.Fatal(err)
	}
	if shape, err := cdn.current(); err != nil || shape != nil {
		t.Fatal("unselected CDN listener changed")
	}
	write(`{"schema":1,"listeners":{"10004":{"chunkBytes":65536,"maxDelayMs":4}}}`)
	p.checked = time.Time{}
	shape, err := p.current()
	if err != nil || shape.ChunkBytes != 65536 || old.ChunkBytes != 16384 {
		t.Fatal("reload mutated an existing connection policy")
	}
	write(`{"schema":1,"listeners":{"10004":{"chunkBytes":1,"maxDelayMs":4}}}`)
	p.checked = time.Time{}
	shape, err = p.current()
	if err == nil || shape.ChunkBytes != 65536 {
		t.Fatal("invalid reload did not retain last good policy")
	}
	write(`{"schema":1,"listeners":{}}`)
	p.checked = time.Time{}
	shape, err = p.current()
	if err != nil || shape != nil {
		t.Fatal("policy could not disable shaping")
	}
}

func TestDownloadShapeRejectsMalformedAndUnboundedPolicy(t *testing.T) {
	for _, raw := range []string{
		`{}`, `{"schema":2,"listeners":{}}`, `{"schema":1,"listeners":null}`,
		`{"schema":1,"listeners":{},"unknown":true}`, `{"schema":1,"listeners":{}} {}`,
		`{"schema":1,"listeners":{"010004":{"chunkBytes":16384,"maxDelayMs":2}}}`,
		`{"schema":1,"listeners":{"0":{"chunkBytes":16384,"maxDelayMs":2}}}`,
		`{"schema":1,"listeners":{"65536":{"chunkBytes":16384,"maxDelayMs":2}}}`,
		`{"schema":1,"listeners":{"10004":null}}`,
		`{"schema":1,"listeners":{"10004":{"chunkBytes":262145,"maxDelayMs":2}}}`,
		`{"schema":1,"listeners":{"10004":{"chunkBytes":16384,"maxDelayMs":26}}}`,
		string(bytes.Repeat([]byte(" "), 65537)),
	} {
		if _, err := parseDownloadShape([]byte(raw)); err == nil {
			t.Errorf("accepted malformed policy: %.90s", raw)
		}
	}
}

func BenchmarkDownloadShapeBulk(b *testing.B) {
	payload := bytes.Repeat([]byte("x"), 65536)
	for _, enabled := range []bool{false, true} {
		b.Run(map[bool]string{false: "stock", true: "shaped"}[enabled], func(b *testing.B) {
			w := &discardShapeWriter{}
			c := &httpServerConn{Instance: done.New(), ResponseWriter: w}
			if enabled {
				c.shaping = &downloadShapeState{config: downloadShape{ChunkBytes: 65536, MaxDelayMs: 2}}
			}
			defer c.Close()
			b.SetBytes(int64(len(payload)))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := c.Write(payload); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

type discardShapeWriter struct{}

func (*discardShapeWriter) Header() http.Header         { return nil }
func (*discardShapeWriter) WriteHeader(int)             {}
func (*discardShapeWriter) Write(p []byte) (int, error) { return len(p), nil }
func (*discardShapeWriter) Flush()                      {}

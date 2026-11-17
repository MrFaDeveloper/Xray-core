package splithttp

// Optional server-side buffering. No bytes are inserted into the XHTTP stream;
// padding belongs to the external TLS terminator. Unset environment preserves
// the stock flush path, including CDN/packet-up listeners.
import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"sync"
	"time"
)

type downloadShape struct {
	ChunkBytes int `json:"chunkBytes"`
	MaxDelayMs int `json:"maxDelayMs"`
}

type downloadShapeDocument struct {
	Schema    int                       `json:"schema"`
	Listeners map[string]*downloadShape `json:"listeners"`
}

func parseDownloadShape(raw []byte) (*downloadShapeDocument, error) {
	if len(raw) > 64*1024 {
		return nil, fmt.Errorf("XHTTP shaping policy exceeds 64 KiB")
	}
	var doc downloadShapeDocument
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(&doc); err != nil {
		return nil, fmt.Errorf("invalid XHTTP shaping policy: %w", err)
	}
	if d.Decode(new(any)) != io.EOF {
		return nil, fmt.Errorf("trailing data in XHTTP shaping policy")
	}
	if doc.Schema != 1 || doc.Listeners == nil {
		return nil, fmt.Errorf("XHTTP shaping needs schema1 and listeners")
	}
	for key, shape := range doc.Listeners {
		port, err := strconv.Atoi(key)
		if err != nil || port < 1 || port > 65535 || strconv.Itoa(port) != key {
			return nil, fmt.Errorf("invalid shaping listener port")
		}
		if shape == nil || shape.ChunkBytes < 16384 || shape.ChunkBytes > 262144 || shape.MaxDelayMs < 1 || shape.MaxDelayMs > 25 {
			return nil, fmt.Errorf("shaping needs chunkBytes16384..262144 and maxDelayMs1..25")
		}
	}
	return &doc, nil
}

// Invalid explicit policy fails startup. A malformed live update retains the
// last good policy, reports the error and is retried. Connections keep a copy.
type downloadShapePolicy struct {
	mu         sync.Mutex
	path, port string
	checked    time.Time
	raw        []byte
	document   *downloadShapeDocument
	loadErr    error
}

func newDownloadShapePolicy(port int) (*downloadShapePolicy, error) {
	path := os.Getenv("XRAY_XHTTP_SHAPING_POLICY")
	if path == "" {
		return nil, nil
	}
	p := &downloadShapePolicy{path: path, port: strconv.Itoa(port)}
	if err := p.reload(); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *downloadShapePolicy) reload() error {
	f, err := os.Open(p.path)
	if err != nil {
		return fmt.Errorf("read XHTTP shaping policy: %w", err)
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, 64*1024+1))
	if err != nil {
		return fmt.Errorf("read XHTTP shaping policy: %w", err)
	}
	if bytes.Equal(raw, p.raw) && p.document != nil {
		return nil
	}
	doc, err := parseDownloadShape(raw)
	if err != nil {
		return err
	}
	p.raw, p.document = raw, doc
	return nil
}

func (p *downloadShapePolicy) current() (*downloadShape, error) {
	if p == nil {
		return nil, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	var changedError error
	if time.Since(p.checked) >= time.Second {
		p.checked = time.Now()
		err := p.reload()
		if err != nil && (p.loadErr == nil || err.Error() != p.loadErr.Error()) {
			changedError = err
		}
		p.loadErr = err
	}
	if shape := p.document.Listeners[p.port]; shape != nil {
		copy := *shape
		return &copy, changedError
	}
	return nil, changedError
}

// Every field uses httpServerConn.Mutex. Timer generations prevent an already
// queued old callback from flushing data belonging to a newer timer. Close and
// abort mark Done under the same mutex: no ResponseWriter call can occur after
// ServeHTTP returns, even when Stop races with a queued callback.
type downloadShapeState struct {
	config     downloadShape
	pending    []byte
	timer      *time.Timer
	generation uint64
	err        error
}

func (c *httpServerConn) stopShapeTimerLocked() {
	s := c.shaping
	s.generation++
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
}

func (c *httpServerConn) flushShapeLocked() error {
	s := c.shaping
	c.stopShapeTimerLocked()
	if len(s.pending) == 0 {
		return s.err
	}
	n, err := c.ResponseWriter.Write(s.pending)
	if err == nil && n != len(s.pending) {
		err = io.ErrShortWrite
	}
	s.pending = s.pending[:0]
	if err == nil {
		c.ResponseWriter.(interface{ Flush() }).Flush()
	} else {
		s.err = err
		c.Instance.Close()
	}
	return err
}

func (c *httpServerConn) writeShapedLocked(data []byte) (int, error) {
	s := c.shaping
	if s.err != nil {
		return 0, s.err
	}
	accepted := 0
	for len(data) > 0 {
		// Bulk chunks have no copy, timer or rate cap.
		if len(s.pending) == 0 && len(data) >= s.config.ChunkBytes {
			part := data[:s.config.ChunkBytes]
			n, err := c.ResponseWriter.Write(part)
			accepted += n
			if err == nil && n != len(part) {
				err = io.ErrShortWrite
			}
			if err != nil {
				s.err = err
				c.Instance.Close()
				return accepted, err
			}
			c.ResponseWriter.(interface{ Flush() }).Flush()
			data = data[len(part):]
			continue
		}
		if s.pending == nil {
			s.pending = make([]byte, 0, s.config.ChunkBytes)
		}
		n := min(len(data), s.config.ChunkBytes-len(s.pending))
		s.pending = append(s.pending, data[:n]...)
		data = data[n:]
		accepted += n
		if len(s.pending) == s.config.ChunkBytes {
			if err := c.flushShapeLocked(); err != nil {
				return accepted, err
			}
		}
	}
	if len(s.pending) > 0 && s.timer == nil {
		s.generation++
		generation := s.generation
		s.timer = time.AfterFunc(time.Duration(s.config.MaxDelayMs)*time.Millisecond, func() {
			c.Lock()
			defer c.Unlock()
			if !c.Done() && c.shaping.generation == generation {
				c.flushShapeLocked()
			}
		})
	}
	return accepted, nil
}

// A cancelled request discards unsent bytes. Graceful Close flushes its tail.
func (c *httpServerConn) abort() {
	c.Lock()
	defer c.Unlock()
	if c.shaping != nil {
		c.stopShapeTimerLocked()
		c.shaping.pending = nil
	}
	c.Instance.Close()
}

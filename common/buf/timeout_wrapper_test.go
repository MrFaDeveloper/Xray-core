package buf_test

import (
	"io"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/xtls/xray-core/common/buf"
)

type timeoutSequenceReader struct {
	started chan struct{}
	release chan struct{}
	calls   atomic.Int32
}

func (r *timeoutSequenceReader) ReadMultiBuffer() (MultiBuffer, error) {
	switch r.calls.Add(1) {
	case 1:
		close(r.started)
		<-r.release
		return MergeBytes(nil, []byte("first")), io.EOF
	case 2:
		return MergeBytes(nil, []byte("second")), nil
	default:
		return nil, io.EOF
	}
}

type atomicCounter struct{ value atomic.Int64 }

func (c *atomicCounter) Value() int64      { return c.value.Load() }
func (c *atomicCounter) Set(v int64) int64 { return c.value.Swap(v) }
func (c *atomicCounter) Add(v int64) int64 { return c.value.Add(v) }

func TestTimeoutWrapperReaderResumesSingleReadAndCountsOnce(t *testing.T) {
	underlying := &timeoutSequenceReader{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	counter := &atomicCounter{}
	reader := &TimeoutWrapperReader{Reader: underlying, Counter: counter}

	mb, err := reader.ReadMultiBufferTimeout(0)
	if err != ErrReadTimeout || mb != nil {
		t.Fatalf("first call = (%v, %v), want (nil, ErrReadTimeout)", mb, err)
	}
	select {
	case <-underlying.started:
	case <-time.After(time.Second):
		t.Fatal("underlying read did not start")
	}
	if got := underlying.calls.Load(); got != 1 {
		t.Fatalf("underlying reads after timeout = %d, want 1", got)
	}
	if got := counter.Value(); got != 0 {
		t.Fatalf("counter after timeout = %d, want 0", got)
	}

	close(underlying.release)
	mb, err = reader.ReadMultiBufferTimeout(time.Second)
	if err != io.EOF {
		ReleaseMulti(mb)
		t.Fatalf("resumed call error = %v, want EOF", err)
	}
	if got := multiBufferString(mb); got != "first" {
		ReleaseMulti(mb)
		t.Fatalf("resumed payload = %q, want %q", got, "first")
	}
	ReleaseMulti(mb)
	if got := counter.Value(); got != int64(len("first")) {
		t.Fatalf("counter after resumed data+EOF = %d, want %d", got, len("first"))
	}

	mb, err = reader.ReadMultiBuffer()
	if err != nil {
		ReleaseMulti(mb)
		t.Fatalf("successive read error = %v, want nil", err)
	}
	if got := multiBufferString(mb); got != "second" {
		ReleaseMulti(mb)
		t.Fatalf("successive payload = %q, want %q", got, "second")
	}
	ReleaseMulti(mb)
	if got := counter.Value(); got != int64(len("first")+len("second")) {
		t.Fatalf("counter after successive read = %d, want %d", got, len("first")+len("second"))
	}
	if got := underlying.calls.Load(); got != 2 {
		t.Fatalf("total underlying reads = %d, want 2", got)
	}
}

func multiBufferString(mb MultiBuffer) string {
	payload := make([]byte, mb.Len())
	mb.Copy(payload)
	return string(payload)
}

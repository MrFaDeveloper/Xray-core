package splithttp

import (
	"net/http"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/signal/done"
)

type paddingRecorder struct {
	writes chan string
}

func (r *paddingRecorder) Header() http.Header { return make(http.Header) }
func (r *paddingRecorder) WriteHeader(int)     {}
func (r *paddingRecorder) Flush()              {}
func (r *paddingRecorder) Write(data []byte) (int, error) {
	r.writes <- string(data)
	return len(data), nil
}

func TestUploadPaddingLifetime(t *testing.T) {
	for _, closeRequest := range []bool{false, true} {
		name := "stream"
		if closeRequest {
			name = "request"
		}
		t.Run(name, func(t *testing.T) {
			writer := &paddingRecorder{writes: make(chan string, 2)}
			conn := &httpServerConn{Instance: done.New(), ResponseWriter: writer}
			requestDone := make(chan struct{})
			stopped := make(chan struct{})
			go func() {
				defer close(stopped)
				conn.writeUploadPadding(requestDone, &RangeConfig{From: 7, To: 7}, &RangeConfig{From: 80, To: 80})
			}()
			select {
			case data := <-writer.writes:
				if data != "XXXXXXX" {
					t.Fatalf("unexpected first padding %q", data)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("first padding did not arrive")
			}
			if closeRequest {
				close(requestDone)
			} else {
				conn.Close()
			}
			select {
			case <-stopped:
			case <-time.After(2 * time.Second):
				t.Fatal("padding did not stop after upload closed")
			}
		})
	}
}

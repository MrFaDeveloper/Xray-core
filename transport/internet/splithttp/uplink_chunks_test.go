package splithttp

import (
	"net/http"
	"reflect"
	"testing"
)

func headerRequest(headers map[string]string) *http.Request {
	r := &http.Request{Header: make(http.Header)}
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	return r
}

func TestHeaderUplinkChunks(t *testing.T) {
	for _, tc := range []struct {
		name    string
		headers map[string]string
		want    []string
	}{
		{"none", nil, nil},
		{"single", map[string]string{"k-0": "a"}, []string{"a"}},
		{"several", map[string]string{"k-0": "a", "k-1": "b", "k-2": "c"}, []string{"a", "b", "c"}},
		{"gap stops the loop", map[string]string{"k-0": "a", "k-2": "c"}, []string{"a"}},
		{"empty value stops the loop", map[string]string{"k-0": "", "k-1": "b"}, nil},
		{"other names ignored", map[string]string{"x-0": "a", "k-0": "b"}, []string{"b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := headerUplinkChunks(headerRequest(tc.headers), "k")
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func cookieRequest(pairs ...[2]string) *http.Request {
	r := &http.Request{Header: make(http.Header)}
	for _, p := range pairs {
		r.AddCookie(&http.Cookie{Name: p[0], Value: p[1]})
	}
	return r
}

func TestCookieUplinkChunks(t *testing.T) {
	for _, tc := range []struct {
		name  string
		pairs [][2]string
		want  []string
	}{
		{"none", nil, nil},
		{"single", [][2]string{{"k_0", "a"}}, []string{"a"}},
		{"several", [][2]string{{"k_0", "a"}, {"k_1", "b"}, {"k_2", "c"}}, []string{"a", "b", "c"}},
		{"gap stops the loop", [][2]string{{"k_0", "a"}, {"k_2", "c"}}, []string{"a"}},
		{"empty value continues", [][2]string{{"k_0", ""}, {"k_1", "b"}}, []string{"", "b"}},
		{"first duplicate wins", [][2]string{{"k_0", "first"}, {"k_0", "second"}}, []string{"first"}},
		{"other names ignored", [][2]string{{"x_0", "a"}, {"k_0", "b"}}, []string{"b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := cookieUplinkChunks(cookieRequest(tc.pairs...), "k")
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

// A cookie jar with many chunks must be parsed once, not once per chunk: the
// number of allocations should not grow with the number of chunks squared.
func BenchmarkCookieUplinkChunks(b *testing.B) {
	pairs := make([][2]string, 0, 16)
	for i := 0; i < 16; i++ {
		pairs = append(pairs, [2]string{"k_" + string(rune('a'+i)), "value"})
	}
	r := cookieRequest(pairs...)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = cookieUplinkChunks(r, "k")
	}
}

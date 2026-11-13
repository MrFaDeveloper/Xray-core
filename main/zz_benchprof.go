//go:build benchprof

package main

import (
	"encoding/json"
	"net/http"
	_ "net/http/pprof"
	"os"
	"runtime"
)

func init() {
	http.HandleFunc("/debug/benchvars", func(w http.ResponseWriter, _ *http.Request) {
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		json.NewEncoder(w).Encode(map[string]any{
			"pid": os.Getpid(), "allocated_bytes": m.TotalAlloc, "mallocs": m.Mallocs,
			"heap_bytes": m.HeapAlloc, "gc_cycles": m.NumGC,
		})
	})
	address := os.Getenv("BENCH_PPROF_ADDR")
	if address == "" {
		address = "127.0.0.1:6060"
	}
	go http.ListenAndServe(address, nil)
}

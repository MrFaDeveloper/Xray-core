package hysteria

import (
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestApplicationIdleTracksLastStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var expired atomic.Int32
		idle := newApplicationIdle(time.Minute, func() { expired.Add(1) })
		defer idle.stop()
		idle.open()
		idle.open()
		idle.closeStream()
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if expired.Load() != 0 {
			t.Fatal("closed a connection with an open stream")
		}
		idle.closeStream()
		time.Sleep(50 * time.Second)
		idle.open()
		idle.closeStream()
		time.Sleep(20 * time.Second)
		synctest.Wait()
		if expired.Load() != 0 {
			t.Fatal("a previous deadline closed a reused connection")
		}
		time.Sleep(41 * time.Second)
		synctest.Wait()
		if expired.Load() != 1 {
			t.Fatalf("idle cleanup count: %d", expired.Load())
		}
	})
}

func TestApplicationIdleWithoutRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var expired atomic.Int32
		unused := newApplicationIdle(time.Second, func() { expired.Add(1) })
		stopped := newApplicationIdle(time.Second, func() { t.Error("callback after shutdown") })
		stopped.stop()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		unused.stop()
		if expired.Load() != 1 {
			t.Fatal("empty transport was retained")
		}
	})
}

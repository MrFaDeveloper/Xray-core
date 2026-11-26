package mux

import "testing"

func TestTrackedSessionClosesOnce(t *testing.T) {
	manager := NewSessionManager()
	var opened, closed int
	session := manager.allocate(&ClientStrategy{MaxConcurrency: 1}, nil, nil, func() func() {
		opened++
		return func() { closed++ }
	})
	if session == nil || opened != 1 || closed != 0 {
		t.Fatal("callback did not follow successful allocation")
	}
	if s := manager.allocate(&ClientStrategy{MaxConcurrency: 1}, nil, nil, func() func() {
		t.Fatal("callback invoked for a rejected allocation")
		return nil
	}); s != nil {
		t.Fatal("over-capacity session accepted")
	}
	_ = manager.Close()
	_ = session.Close(false)
	if closed != 1 {
		t.Fatalf("close callback ran %d times", closed)
	}
}

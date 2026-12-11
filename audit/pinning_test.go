package audit

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// TestInFlightRequestSurvivesManySwitches holds one scope open across a burst
// of switches and asserts every decision stays on its original version. This
// is the direct proof that a single request never applies two versions.
func TestInFlightRequestSurvivesManySwitches(t *testing.T) {
	mgr := NewManager()
	defer mgr.Close()
	if err := mgr.Publish(mustCompile(t, fullPolicy(1))); err != nil {
		t.Fatal(err)
	}

	scope, err := mgr.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	defer scope.Release()

	for v := int64(2); v <= 10; v++ {
		if err := mgr.Switch(mustCompile(t, fullPolicy(v))); err != nil {
			t.Fatal(err)
		}
	}
	if mgr.ActiveVersion() != 10 {
		t.Fatalf("active version want 10, got %d", mgr.ActiveVersion())
	}

	for i := 0; i < 100; i++ {
		d := scope.Evaluate(Request{
			ID:     fmt.Sprintf("held-%d", i),
			Method: "GET",
			Path:   "/api/x",
		})
		if d.PolicyVersion != 1 || d.RuleID != "rule-v1" {
			t.Fatalf("held scope straddled to v%d: %+v", d.PolicyVersion, d)
		}
	}
}

// TestSwitchLatencyBoundedWithSlowRequests ensures Switch never waits on
// slow in-flight requests beyond the bounded drain; the new version is
// visible immediately even though the old snapshot stays referenced.
func TestSwitchLatencyBoundedWithSlowRequests(t *testing.T) {
	mgr := NewManager()
	defer mgr.Close()
	if err := mgr.Publish(mustCompile(t, fullPolicy(1))); err != nil {
		t.Fatal(err)
	}

	held := make([]*Scope, 0, 25)
	for i := 0; i < 25; i++ {
		s, err := mgr.Acquire()
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, s)
	}

	start := time.Now()
	if err := mgr.Switch(mustCompile(t, fullPolicy(2))); err != nil {
		t.Fatal(err)
	}
	latency := time.Since(start)

	if mgr.ActiveVersion() != 2 {
		t.Fatal("new version not visible immediately after switch")
	}
	if latency > drainTimeout+200*time.Millisecond {
		t.Fatalf("switch blocked on slow requests: %s", latency)
	}

	var wg sync.WaitGroup
	for _, s := range held {
		wg.Add(1)
		go func(s *Scope) { defer wg.Done(); s.Release() }(s)
	}
	wg.Wait()
}

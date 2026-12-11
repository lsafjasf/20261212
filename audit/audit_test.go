package audit

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func fullPolicy(version int64) *Policy {
	return &Policy{
		Version:   version,
		Revision:  fmt.Sprintf("rev-%d", version),
		UpdatedAt: time.Now(),
		Rules: []Rule{
			{
				ID:       fmt.Sprintf("rule-v%d", version),
				Paths:    []string{"/api/*"},
				Methods:  []string{},
				Level:    LevelInfo,
				Sampling: 1.0,
			},
		},
	}
}

type fataler interface {
	Fatalf(format string, args ...any)
}

func mustCompile(t fataler, p *Policy) *Snapshot {
	s, err := p.Compile()
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	return s
}

// TestSwitchPinsOneVersionPerRequest is the core invariant: a request that
// spans a switch keeps evaluating under its acquired version, while new
// requests immediately see the new version.
func TestSwitchPinsOneVersionPerRequest(t *testing.T) {
	mgr := NewManager()
	if err := mgr.Publish(mustCompile(t, fullPolicy(1))); err != nil {
		t.Fatal(err)
	}

	oldScope, err := mgr.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	if oldScope.Version() != 1 {
		t.Fatalf("want v1, got %d", oldScope.Version())
	}

	if err := mgr.Switch(mustCompile(t, fullPolicy(2))); err != nil {
		t.Fatal(err)
	}

	newScope, err := mgr.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	if newScope.Version() != 2 {
		t.Fatalf("new request want v2, got %d", newScope.Version())
	}
	d := newScope.Evaluate(Request{ID: "r2", Method: "GET", Path: "/api/x"})
	if d.PolicyVersion != 2 || d.RuleID != "rule-v2" {
		t.Fatalf("new scope evaluated wrong version: %+v", d)
	}

	// The in-flight scope must still see v1 and its rule, never v2.
	d = oldScope.Evaluate(Request{ID: "r1", Method: "GET", Path: "/api/x"})
	if d.PolicyVersion != 1 || d.RuleID != "rule-v1" {
		t.Fatalf("in-flight scope straddled versions: %+v", d)
	}

	oldScope.Release()
	newScope.Release()
}

// TestConcurrentSwitchNoMixedVersions runs requests that overlap many
// switches and proves every emitted event matches exactly the version the
// request was pinned to (zero wrong records) and nothing is silently lost
// (zero missed records).
func TestConcurrentSwitchNoMixedVersions(t *testing.T) {
	const switchCount = 30
	const workers = 16
	const perWorker = 2000

	mgr := NewManager()
	sink := NewMemorySink(workers * perWorker * 2)

	policies := make(map[int64]*Snapshot, switchCount+1)
	if err := mgr.Publish(mustCompile(t, fullPolicy(1))); err != nil {
		t.Fatal(err)
	}
	policies[1] = mustCompile(t, fullPolicy(1))

	stop := make(chan struct{})
	var switched atomic.Int64
	go func() {
		v := int64(2)
		for {
			select {
			case <-stop:
				return
			default:
				snap := mustCompile(t, fullPolicy(v))
				policies[v] = snap
				if err := mgr.Switch(snap); err != nil {
					return
				}
				switched.Add(1)
				if v > switchCount {
					return
				}
				v++
				time.Sleep(time.Millisecond)
			}
		}
	}()

	var wg sync.WaitGroup
	var total atomic.Int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				req := Request{
					ID:     fmt.Sprintf("w%d-%d", w, i),
					Method: "POST",
					Path:   "/api/order",
				}
				scope, err := mgr.Acquire()
				if err != nil {
					t.Error(err)
					return
				}
				expected := scope.Evaluate(req)
				got, err := scope.Record(sink, req)
				scope.Release()
				if err != nil {
					t.Errorf("record: %v", err)
					return
				}
				if got != expected {
					t.Errorf("decision mismatch on %s: %+v vs %+v", req.ID, got, expected)
					return
				}
				total.Add(1)
			}
		}(w)
	}
	wg.Wait()
	close(stop)

	if switched.Load() == 0 {
		t.Fatal("no switches occurred during the run")
	}

	events := sink.Drain()
	want := total.Load()
	if int64(len(events)) != want {
		t.Fatalf("missed records: got %d events, want %d", len(events), want)
	}

	// Re-derive the correct rule id for every event from its pinned version.
	for _, ev := range events {
		snap, ok := policies[ev.PolicyVersion]
		if !ok {
			t.Fatalf("event for unknown version %d", ev.PolicyVersion)
		}
		wantRule := snap.rules[0].id
		if ev.RuleID != wantRule {
			t.Fatalf("wrong record: event v%d tagged %s, want %s",
				ev.PolicyVersion, ev.RuleID, wantRule)
		}
		if ev.PolicyVersion < 1 || ev.PolicyVersion > switchCount+1 {
			t.Fatalf("event version out of range: %d", ev.PolicyVersion)
		}
	}

	ms := mgr.Metrics()
	if ms.Errors != 0 || ms.WriteErrors != 0 {
		t.Fatalf("expected zero errors, got %+v", ms)
	}
}

func TestSwitchRejectsNonMonotonicVersion(t *testing.T) {
	mgr := NewManager()
	if err := mgr.Publish(mustCompile(t, fullPolicy(3))); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Switch(mustCompile(t, fullPolicy(3))); err != ErrBadVersion {
		t.Fatalf("want ErrBadVersion, got %v", err)
	}
	if err := mgr.Switch(mustCompile(t, fullPolicy(2))); err != ErrBadVersion {
		t.Fatalf("want ErrBadVersion, got %v", err)
	}
	if mgr.ActiveVersion() != 3 {
		t.Fatalf("active version changed after failed switch: %d", mgr.ActiveVersion())
	}
}

func TestFailClosedBeforePolicy(t *testing.T) {
	mgr := NewManager()
	sink := NewMemorySink(8)
	eng := NewEngine(mgr, sink)
	if _, err := eng.AuditRequest(Request{ID: "x", Method: "GET", Path: "/api/a"}); err != ErrNoPolicy {
		t.Fatalf("want ErrNoPolicy, got %v", err)
	}
	if mgr.Metrics().Errors != 1 {
		t.Fatal("fail-closed request not counted")
	}
}

func TestRetiredSnapshotIsReclaimed(t *testing.T) {
	mgr := NewManager()
	if err := mgr.Publish(mustCompile(t, fullPolicy(1))); err != nil {
		t.Fatal(err)
	}
	scope, _ := mgr.Acquire()
	if err := mgr.Switch(mustCompile(t, fullPolicy(2))); err != nil {
		t.Fatal(err)
	}
	// Old snapshot stays retained while the scope is alive.
	deadline := time.Now().Add(100 * time.Millisecond)
	for time.Now().Before(deadline) {
		mgr.switchMu.Lock()
		pending := len(mgr.retired)
		mgr.switchMu.Unlock()
		if pending == 0 {
			t.Fatal("retired snapshot reclaimed before scope release")
		}
		time.Sleep(time.Millisecond)
	}
	scope.Release()

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mgr.switchMu.Lock()
		pending := len(mgr.retired)
		mgr.switchMu.Unlock()
		if pending == 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("retired snapshot was never reclaimed")
}

func TestSamplingBoundsAndDeterminism(t *testing.T) {
	p := &Policy{Version: 1, Rules: []Rule{{
		ID: "bad", Paths: []string{"/x"}, Sampling: 1.5,
	}}}
	if _, err := p.Compile(); err != ErrBadSampling {
		t.Fatalf("want ErrBadSampling, got %v", err)
	}

	mgr := NewManager()
	snap := mustCompile(t, &Policy{Version: 1, Rules: []Rule{{
		ID: "half", Paths: []string{"/api/*"}, Level: LevelWarn, Sampling: 0.5,
	}}})
	if err := mgr.Publish(snap); err != nil {
		t.Fatal(err)
	}
	s1, _ := mgr.Acquire()
	d1 := s1.Evaluate(Request{ID: "stable", Method: "GET", Path: "/api/a"})
	d2 := s1.Evaluate(Request{ID: "stable", Method: "GET", Path: "/api/a"})
	if d1.Record != d2.Record {
		t.Fatal("same request+version must sample deterministically")
	}
	s1.Release()
}

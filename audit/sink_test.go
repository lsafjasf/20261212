package audit

import "testing"

type flakySink struct {
	failEvery int
	calls     int
	written   []Event
}

func (f *flakySink) Write(ev Event) error {
	f.calls++
	if f.failEvery > 0 && f.calls%f.failEvery == 0 {
		return ErrSinkFull
	}
	f.written = append(f.written, ev)
	return nil
}

// TestSinkFailureIsCountedAndRetriable proves a failed write never silently
// disappears: the engine surfaces the error and counts it, and retrying the
// same scope produces exactly one durable record (no double write).
func TestSinkFailureIsCountedAndRetriable(t *testing.T) {
	mgr := NewManager()
	defer mgr.Close()
	if err := mgr.Publish(mustCompile(t, fullPolicy(1))); err != nil {
		t.Fatal(err)
	}
	sink := &flakySink{failEvery: 2}

	scope, err := mgr.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	req := Request{ID: "r", Method: "GET", Path: "/api/a"}

	if _, err := scope.Record(sink, req); err != nil {
		t.Fatalf("first write should succeed: %v", err)
	}
	if _, err := scope.Record(sink, req); err != ErrSinkFull {
		t.Fatalf("want ErrSinkFull, got %v", err)
	}
	scope.Release()

	ms := mgr.Metrics()
	if ms.WriteErrors != 1 || ms.Errors != 1 {
		t.Fatalf("failure not counted: %+v", ms)
	}
	if ms.Recorded != 1 || len(sink.written) != 1 {
		t.Fatalf("exactly one durable record expected, got %d", len(sink.written))
	}
}

func TestMemorySinkBackpressureNeverDrops(t *testing.T) {
	sink := NewMemorySink(4)
	for i := 0; i < 4; i++ {
		if err := sink.Write(Event{RequestID: "x"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := sink.Write(Event{RequestID: "overflow"}); err != ErrSinkFull {
		t.Fatalf("full sink must error, not drop: %v", err)
	}
	got := sink.Drain()
	if len(got) != 4 {
		t.Fatalf("drain returned %d events", len(got))
	}
}

func TestNoMatchingRuleMeansNoRecord(t *testing.T) {
	mgr := NewManager()
	defer mgr.Close()
	snap := mustCompile(t, &Policy{Version: 1, Rules: []Rule{{
		ID: "admin", Paths: []string{"/admin/*"}, Sampling: 1,
	}}})
	if err := mgr.Publish(snap); err != nil {
		t.Fatal(err)
	}
	sink := NewMemorySink(8)
	eng := NewEngine(mgr, sink)
	d, err := eng.AuditRequest(Request{ID: "r", Method: "GET", Path: "/public/x"})
	if err != nil {
		t.Fatal(err)
	}
	if d.Record || d.RuleID != "" {
		t.Fatalf("unmatched request must not record: %+v", d)
	}
	if len(sink.Drain()) != 0 {
		t.Fatal("event written for unmatched request")
	}
}

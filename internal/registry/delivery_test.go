package registry

import "testing"

func TestDeliveryExactlyOnce(t *testing.T) {
	tr := NewDeliveryTracker(nil)
	for i := 0; i < 5; i++ {
		tr.Submit(1, 42, 2)
	}
	for i := 0; i < 3; i++ {
		tr.Submit(2, 42, 1)
	}
	rep := tr.Finalize()
	if rep.AcceptedCount != 2 {
		t.Fatalf("accepted = %d, want 2", rep.AcceptedCount)
	}
	if rep.DuplicateAcceptsSuppressed != 6 {
		t.Fatalf("suppressed = %d, want 6", rep.DuplicateAcceptsSuppressed)
	}
	if !rep.DeliveryExact || rep.DispatchErrors != 0 {
		t.Fatalf("exact-delivery invariant broken: %+v", rep)
	}
}

func TestDeliveryTransientRetrySucceeds(t *testing.T) {
	calls := 0
	tr := NewDeliveryTracker(func(_, _ uint64) bool {
		calls++
		return calls == 1
	})
	if tr.Submit(9, 9, 1) {
		t.Fatal("first attempt should fail transiently")
	}
	if !tr.Submit(9, 9, 1) {
		t.Fatal("retry should be accepted")
	}
	rep := tr.Finalize()
	if rep.AcceptedCount != 1 || rep.TransientErrors != 1 {
		t.Fatalf("retry accounting wrong: %+v", rep)
	}
}

func TestOracleMatchesCluster(t *testing.T) {
	c := NewCluster("c", nil, nil)
	o := NewOracle()
	ops := []SubOp{
		{OpID: 1, Kind: OpRegister, Row: Row{ID: 1, Revision: 1, Active: true}},
		{OpID: 2, Kind: OpRegister, Row: Row{ID: 2, Revision: 1, Active: true}},
		{OpID: 3, Kind: OpRevoke, Row: Row{ID: 1, Revision: 2}},
	}
	for _, op := range ops {
		_, _ = c.Append(op.OpID, op.Kind, op.Row)
		o.Apply(op)
	}
	if c.Checksum() != o.Checksum() {
		t.Fatalf("oracle diverged: %+v vs %+v", c.Checksum(), o.Checksum())
	}
}

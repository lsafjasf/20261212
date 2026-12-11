package quota

import "testing"

func TestLedgerOwnQuotaAndLendingReservation(t *testing.T) {
	ledger := NewLedger("lender", 100)

	for i := 0; i < 60; i++ {
		if !ledger.TryAdmitOwn() {
			t.Fatalf("own admission %d should succeed", i)
		}
	}
	if !ledger.ReserveLend(0, 40) {
		t.Fatal("reserving remaining 40 should succeed")
	}
	if ledger.TryAdmitOwn() {
		t.Fatal("own admission must not consume quota reserved for lending")
	}
	if ledger.ReserveLend(0, 1) {
		t.Fatal("reserving one more token must exceed base quota")
	}

	snap := ledger.Snapshot()
	if snap.OwnUsed != 60 || snap.LentReserved != 40 || snap.Free != 0 {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}
	if !snap.NonNegative() {
		t.Fatalf("negative snapshot: %+v", snap)
	}

	if err := ledger.SettleLent(0, 40, 12); err != nil {
		t.Fatal(err)
	}
	snap = ledger.Snapshot()
	if snap.LentReserved != 0 || snap.ExternalUsed != 12 || snap.Free != 28 {
		t.Fatalf("settlement snapshot mismatch: %+v", snap)
	}
	for i := 0; i < 28; i++ {
		if !ledger.TryAdmitOwn() {
			t.Fatalf("remaining free token %d should be admissible", i)
		}
	}
	if ledger.TryAdmitOwn() {
		t.Fatal("28 free tokens must be exhausted exactly")
	}
}

func TestMillionWindowSwitchesHaveZeroCountDrift(t *testing.T) {
	ledger := NewLedger("audit", 1_000)
	const switches = 1_000_000
	var expectedAccepted int64 = 2 * switches
	var expectedRejected int64 = switches

	for id := int64(1); id <= switches; id++ {
		snap, changed, err := ledger.Rotate(WindowID(id))
		if err != nil {
			t.Fatalf("rotate %d: %v", id, err)
		}
		if !changed {
			t.Fatalf("window %d was not changed", id)
		}
		if snap.Window != WindowID(id-1) {
			t.Fatalf("archived window = %d, want %d", snap.Window, id-1)
		}
		if !ledger.TryAdmitOwn() || !ledger.TryAdmitOwn() {
			t.Fatalf("fixed traffic at window %d rejected", id)
		}
		ledger.RecordRejected()
	}

	current := ledger.Snapshot()
	if current.Window != switches {
		t.Fatalf("current window = %d, want %d", current.Window, switches)
	}
	if ledger.RotationCount() != switches {
		t.Fatalf("rotations = %d, want %d", ledger.RotationCount(), switches)
	}
	if ledger.TotalAccepted() != expectedAccepted {
		t.Fatalf("accepted drift = %d, expected %d", ledger.TotalAccepted()-expectedAccepted, expectedAccepted)
	}
	if ledger.TotalRejected() != expectedRejected {
		t.Fatalf("rejected drift = %d, expected %d", ledger.TotalRejected()-expectedRejected, expectedRejected)
	}
	if current.Accepted != 2 || current.Rejected != 1 {
		t.Fatalf("current window counters = accepted %d rejected %d", current.Accepted, current.Rejected)
	}
	cumulative := ledger.CumulativeSnapshot()
	if cumulative.Accepted != expectedAccepted-2 || cumulative.Rejected != expectedRejected-1 {
		t.Fatalf("archived totals mismatch: %+v", cumulative)
	}
}

func TestRotateRejectsOutOfOrderWindow(t *testing.T) {
	ledger := NewLedger("region", 10)
	if _, _, err := ledger.Rotate(7); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ledger.Rotate(6); err != ErrInvalidWindow {
		t.Fatalf("expected ErrInvalidWindow, got %v", err)
	}
	if _, changed, err := ledger.Rotate(7); err != nil || changed {
		t.Fatalf("same window should be a no-op: changed=%v err=%v", changed, err)
	}
}

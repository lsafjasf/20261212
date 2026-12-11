package executor

import "testing"

func TestReservationGuaranteesFirstRoundShare(t *testing.T) {
	r := newReservation(4, 2)

	for i := 0; i < 2; i++ {
		if !r.tryAcquireRetry() {
			t.Fatalf("retry slot %d was not granted", i)
		}
	}
	if r.tryAcquireRetry() {
		t.Fatal("retry acquired more than its reserved slots")
	}

	for i := 0; i < 2; i++ {
		if !r.tryAcquireFirst(true) {
			t.Fatalf("first-round base slot %d was not granted", i)
		}
	}
	if r.tryAcquireFirst(true) {
		t.Fatal("first-round work borrowed a slot while a retry was waiting")
	}

	r.release(retrySlot)
	if r.tryAcquireFirst(true) {
		t.Fatal("first-round work took a slot freed for a waiting retry")
	}
	if !r.tryAcquireRetry() {
		t.Fatal("retry could not reclaim its reserved slot")
	}
}

func TestReservationBorrowsIdleRetryCapacity(t *testing.T) {
	r := newReservation(4, 2)

	for i := 0; i < 4; i++ {
		if !r.tryAcquireFirst(false) {
			t.Fatalf("first-round slot %d was not granted while retries were idle", i)
		}
	}
	if r.tryAcquireFirst(false) {
		t.Fatal("reservation exceeded total capacity")
	}
	if r.tryAcquireRetry() {
		t.Fatal("retry exceeded total capacity")
	}
}

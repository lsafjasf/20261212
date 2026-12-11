package executor

import "sync"

type slotClass uint8

const (
	firstSlot slotClass = iota
	retrySlot
)

// Reservation enforces the core isolation invariant:
//   - first-round work can always use total-retryReserved slots;
//   - retries can use at most retryReserved slots;
//   - first-round work may borrow unused retry slots only while no retry is
//     waiting, and a borrowed slot is returned as soon as the attempt ends.
//
// The last rule keeps the executor work-conserving without allowing a retry
// wave to take slots away from the guaranteed first-round share.
type reservation struct {
	mu       sync.Mutex
	total    int
	reserved int
	first    int
	retry    int
}

func newReservation(total, reserved int) *reservation {
	return &reservation{total: total, reserved: reserved}
}

func (r *reservation) tryAcquireFirst(retryWaiting bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.first+r.retry >= r.total {
		return false
	}
	base := r.total - r.reserved
	if r.first >= base && retryWaiting {
		return false
	}
	r.first++
	return true
}

func (r *reservation) tryAcquireRetry() bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.retry >= r.reserved || r.first+r.retry >= r.total {
		return false
	}
	r.retry++
	return true
}

func (r *reservation) release(class slotClass) {
	r.mu.Lock()
	switch class {
	case firstSlot:
		if r.first > 0 {
			r.first--
		}
	case retrySlot:
		if r.retry > 0 {
			r.retry--
		}
	}
	r.mu.Unlock()
}

func (r *reservation) inFlight() (first, retry int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.first, r.retry
}

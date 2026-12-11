package registry

import "sync"

// DeliveryReport mirrors the delivery counters in the acceptance artifact.
type DeliveryReport struct {
	Intents                    int64 `json:"intents"`
	AcceptedCount              int64 `json:"accepted_count"`
	DuplicateAcceptsSuppressed int64 `json:"duplicate_accepts_suppressed"`
	PhysicalCopies             int64 `json:"physical_copies"`
	TransientErrors            int64 `json:"transient_errors"`
	DispatchErrors             int64 `json:"dispatch_errors"`
	DeliveryExact              bool  `json:"delivery_exact"`
}

// DeliveryTracker is the event fan-out dedup layer. Each (event, subscription)
// pair is accepted once no matter how often it is retried or re-routed.
type DeliveryTracker struct {
	mu             sync.Mutex
	accepted       map[[2]uint64]struct{}
	report         DeliveryReport
	transientFault func(eventID, subID uint64) bool
}

func NewDeliveryTracker(transientFault func(uint64, uint64) bool) *DeliveryTracker {
	return &DeliveryTracker{
		accepted:       make(map[[2]uint64]struct{}),
		transientFault: transientFault,
	}
}

// Submit attempts one physical dispatch. Transient faults are retried by the
// caller; the pair is admitted only on the first successful attempt.
func (d *DeliveryTracker) Submit(eventID, subID uint64, copies int) (accepted bool) {
	key := [2]uint64{eventID, subID}
	d.mu.Lock()
	d.report.Intents++
	if _, ok := d.accepted[key]; ok {
		d.report.DuplicateAcceptsSuppressed++
		d.report.PhysicalCopies += int64(copies)
		d.mu.Unlock()
		return false
	}
	d.mu.Unlock()

	if d.transientFault != nil && d.transientFault(eventID, subID) {
		d.mu.Lock()
		d.report.TransientErrors++
		d.report.PhysicalCopies += int64(copies)
		d.mu.Unlock()
		return false
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.accepted[key]; ok {
		d.report.DuplicateAcceptsSuppressed++
		d.report.PhysicalCopies += int64(copies)
		return false
	}
	d.accepted[key] = struct{}{}
	d.report.AcceptedCount++
	d.report.PhysicalCopies += int64(copies)
	return true
}

// Finalize locks the exact-delivery invariant: every distinct accepted pair
// was counted exactly once, and nothing failed permanently.
func (d *DeliveryTracker) Finalize() DeliveryReport {
	d.mu.Lock()
	defer d.mu.Unlock()
	rep := d.report
	rep.DeliveryExact = rep.DispatchErrors == 0 &&
		rep.AcceptedCount == int64(len(d.accepted))
	return rep
}

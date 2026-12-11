package registry

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Metrics records the invariants and latency signals observed by the registry.
type Metrics struct {
	earlyReturns       atomic.Int64
	duplicateReleases  atomic.Int64
	rejectedDuplicates atomic.Int64
	handovers          atomic.Int64
	maxHandoverNs      atomic.Int64
	maxBackgroundNs    atomic.Int64
	latMu              sync.Mutex
	tenantOpNs         []int64
}

func (m *Metrics) recordHandover(d time.Duration, cls GroupClass) {
	m.handovers.Add(1)
	for {
		cur := m.maxHandoverNs.Load()
		if int64(d) <= cur || m.maxHandoverNs.CompareAndSwap(cur, int64(d)) {
			break
		}
	}
	if cls == Background {
		for {
			cur := m.maxBackgroundNs.Load()
			if int64(d) <= cur || m.maxBackgroundNs.CompareAndSwap(cur, int64(d)) {
				break
			}
		}
	}
}

// RecordTenantOp samples one healthy-tenant operation latency.
func (m *Metrics) RecordTenantOp(d time.Duration) {
	m.latMu.Lock()
	m.tenantOpNs = append(m.tenantOpNs, int64(d))
	m.latMu.Unlock()
}

// Snapshot is a consistent readout of the registry metrics.
type Snapshot struct {
	EarlyReturns       int64
	DuplicateReleases  int64
	RejectedDuplicates int64
	Handovers          int64
	MaxHandover        time.Duration
	MaxBackgroundDefer time.Duration
	TenantOps          int
	TenantP99          time.Duration
}

// Snapshot returns the current metrics, computing the tenant tail latency.
func (m *Metrics) Snapshot() Snapshot {
	m.latMu.Lock()
	lats := make([]int64, len(m.tenantOpNs))
	copy(lats, m.tenantOpNs)
	m.latMu.Unlock()
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	var p99 int64
	if len(lats) > 0 {
		idx := (len(lats)*99 + 99) / 100
		if idx > len(lats) {
			idx = len(lats)
		}
		p99 = lats[idx-1]
	}
	return Snapshot{
		EarlyReturns:       m.earlyReturns.Load(),
		DuplicateReleases:  m.duplicateReleases.Load(),
		RejectedDuplicates: m.rejectedDuplicates.Load(),
		Handovers:          m.handovers.Load(),
		MaxHandover:        time.Duration(m.maxHandoverNs.Load()),
		MaxBackgroundDefer: time.Duration(m.maxBackgroundNs.Load()),
		TenantOps:          len(lats),
		TenantP99:          time.Duration(p99),
	}
}

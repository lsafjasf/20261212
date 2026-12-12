package budget

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	ErrClosed      = errors.New("stack budget manager is closed")
	ErrUnavailable = errors.New("stack budget unavailable")
	ErrTimeout     = errors.New("stack budget wait timed out")
)

const (
	MaxLowPriorityDelay = 10 * time.Second
)

type ClassSnapshot struct {
	Class         string `json:"class"`
	LeaseBytes    int64  `json:"lease_bytes"`
	AssignedBytes int64  `json:"assigned_bytes"`
	TargetBytes   int64  `json:"target_bytes"`
	UsedBytes     int64  `json:"used_bytes"`
	FreeBytes     int64  `json:"free_bytes"`
	Waiters       int    `json:"waiters"`
}

type Snapshot struct {
	BudgetBytes   int64           `json:"budget_bytes"`
	AssignedBytes int64           `json:"assigned_bytes"`
	UsedBytes     int64           `json:"used_bytes"`
	Grants        uint64          `json:"grants"`
	Waits         uint64          `json:"waits"`
	Timeouts      uint64          `json:"timeouts"`
	Rebalances    uint64          `json:"rebalances"`
	Classes       []ClassSnapshot `json:"classes"`
}

type Manager struct {
	mu sync.Mutex

	hard     int64
	assigned [classCount]int64
	target   [classCount]int64
	used     [classCount]int64
	waiting  [classCount]int64

	queues [classCount][priorityCount]waitList

	grants     uint64
	waits      uint64
	timeouts   uint64
	rebalances uint64
	closed     bool
}

func New(hardBytes int64, shares Shares) (*Manager, error) {
	if hardBytes < int64(DeepBytes) {
		return nil, fmt.Errorf("budget %d is smaller than one deep lease", hardBytes)
	}
	if shares == (Shares{}) {
		shares = DefaultShares()
	}
	normalized, err := shares.Normalize()
	if err != nil {
		return nil, err
	}
	m := &Manager{hard: hardBytes}
	m.target = splitBudget(hardBytes, normalized)
	m.assigned = m.target
	return m, nil
}

func splitBudget(total int64, shares Shares) [classCount]int64 {
	var out [classCount]int64
	var fractions [classCount]float64
	var sum int64
	for i, share := range shares {
		exact := share * float64(total)
		out[i] = int64(exact)
		fractions[i] = exact - float64(out[i])
		sum += out[i]
	}
	for sum < total {
		best := 0
		for i := 1; i < len(out); i++ {
			if fractions[i] > fractions[best] {
				best = i
			}
		}
		out[best]++
		fractions[best] = -1
		sum++
	}
	return out
}

// Acquire obtains a fixed-size stack lease. Bytes are reserved before the
// request starts executing and are released only by Lease.Release.
func (m *Manager) Acquire(class Class, priority Priority, maxWait time.Duration) (*Lease, error) {
	if class >= classCount || priority >= priorityCount {
		return nil, fmt.Errorf("invalid class or priority")
	}
	size := class.LeaseBytes()
	now := time.Now()

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, ErrClosed
	}
	if m.assigned[class]-m.used[class] >= size {
		lease := m.takeLocked(class, size)
		m.mu.Unlock()
		return lease, nil
	}
	if maxWait <= 0 {
		m.mu.Unlock()
		return nil, ErrUnavailable
	}
	w := &waiter{
		class:    class,
		priority: priority,
		bytes:    size,
		deadline: now.Add(maxWait),
		result:   make(chan waitResult, 1),
	}
	m.queues[class][priority].pushBack(w)
	m.waiting[class]++
	m.waits++
	m.mu.Unlock()

	timer := time.NewTimer(maxWait)
	select {
	case res := <-w.result:
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		return res.lease, res.err
	case <-timer.C:
		m.cancelWaiter(w)
		select {
		case res := <-w.result:
			if res.lease != nil {
				res.lease.Release()
			}
		default:
		}
		m.mu.Lock()
		m.timeouts++
		m.mu.Unlock()
		return nil, ErrTimeout
	}
}

func (m *Manager) takeLocked(class Class, size int64) *Lease {
	m.used[class] += size
	m.grants++
	return &Lease{manager: m, class: class, bytes: size}
}

func (m *Manager) cancelWaiter(w *waiter) {
	m.mu.Lock()
	m.removeWaiterLocked(w)
	m.mu.Unlock()
}

func (m *Manager) removeWaiterLocked(w *waiter) bool {
	list := &m.queues[w.class][w.priority]
	if !list.remove(w) {
		return false
	}
	m.waiting[w.class]--
	return true
}

func (m *Manager) release(class Class, size int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if size > m.used[class] {
		panic("stack budget underflow")
	}
	m.used[class] -= size
	m.reclaimLocked()
	m.grantLocked()
}

// Rebalance changes the target partition. It never revokes an active lease:
// capacity held by running requests stays assigned until those leases release.
func (m *Manager) Rebalance(shares Shares) (Snapshot, error) {
	normalized, err := shares.Normalize()
	if err != nil {
		return Snapshot{}, err
	}
	desired := splitBudget(m.hard, normalized)

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return Snapshot{}, ErrClosed
	}
	m.target = desired
	m.assigned = desired

	for i := Class(0); i < classCount; i++ {
		need := m.used[i] - m.assigned[i]
		for j := Class(0); need > 0 && j < classCount; j++ {
			slack := m.assigned[j] - m.used[j]
			if slack <= 0 || j == i {
				continue
			}
			take := min(need, slack)
			m.assigned[j] -= take
			m.assigned[i] += take
			need -= take
		}
		if need > 0 {
			panic("stack budget invariant violated during rebalance")
		}
	}
	m.rebalances++
	m.reclaimLocked()
	m.grantLocked()
	return m.snapshotLocked(), nil
}

func (m *Manager) reclaimLocked() {
	for donor := Class(0); donor < classCount; donor++ {
		floor := max(m.target[donor], m.used[donor])
		excess := m.assigned[donor] - floor
		for receiver := Class(0); excess > 0 && receiver < classCount; receiver++ {
			deficit := m.target[receiver] - m.assigned[receiver]
			if deficit <= 0 || receiver == donor {
				continue
			}
			move := min(excess, deficit)
			m.assigned[donor] -= move
			m.assigned[receiver] += move
			excess -= move
		}
	}
}

func (m *Manager) grantLocked() {
	for priority := int(priorityCount) - 1; priority >= 0; priority-- {
		for class := Class(0); class < classCount; class++ {
			list := &m.queues[class][Priority(priority)]
			for w := list.head; w != nil; {
				next := w.next
				if !w.deadline.IsZero() && !time.Now().Before(w.deadline) {
					m.removeWaiterLocked(w)
					w = next
					continue
				}
				if m.assigned[class]-m.used[class] < w.bytes {
					break
				}
				m.removeWaiterLocked(w)
				w.result <- waitResult{lease: m.takeLocked(class, w.bytes)}
				w = next
			}
		}
	}
}

func (m *Manager) Snapshot() Snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snapshotLocked()
}

func (m *Manager) snapshotLocked() Snapshot {
	s := Snapshot{
		BudgetBytes: m.hard,
		Grants:      m.grants,
		Waits:       m.waits,
		Timeouts:    m.timeouts,
		Rebalances:  m.rebalances,
	}
	for i := Class(0); i < classCount; i++ {
		s.UsedBytes += m.used[i]
		s.AssignedBytes += m.assigned[i]
		s.Classes = append(s.Classes, ClassSnapshot{
			Class:         i.String(),
			LeaseBytes:    i.LeaseBytes(),
			AssignedBytes: m.assigned[i],
			TargetBytes:   m.target[i],
			UsedBytes:     m.used[i],
			FreeBytes:     m.assigned[i] - m.used[i],
			Waiters:       int(m.waiting[i]),
		})
	}
	return s
}

func (m *Manager) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	m.closed = true
	for class := Class(0); class < classCount; class++ {
		for priority := Priority(0); priority < priorityCount; priority++ {
			list := &m.queues[class][priority]
			for list.head != nil {
				w := list.head
				m.removeWaiterLocked(w)
				w.result <- waitResult{err: ErrClosed}
			}
		}
	}
}

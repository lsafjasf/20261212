package budget

import (
	"sync/atomic"
	"time"
)

type waitResult struct {
	lease *Lease
	err   error
}

type waiter struct {
	class    Class
	priority Priority
	bytes    int64
	deadline time.Time
	result   chan waitResult
	prev     *waiter
	next     *waiter
}

type waitList struct {
	head *waiter
	tail *waiter
	n    int
}

func (l *waitList) pushBack(w *waiter) {
	w.prev, w.next = l.tail, nil
	if l.tail == nil {
		l.head = w
	} else {
		l.tail.next = w
	}
	l.tail = w
	l.n++
}

func (l *waitList) remove(w *waiter) bool {
	if w.prev == nil && w.next == nil && l.head != w {
		return false
	}
	if w.prev == nil {
		l.head = w.next
	} else {
		w.prev.next = w.next
	}
	if w.next == nil {
		l.tail = w.prev
	} else {
		w.next.prev = w.prev
	}
	w.prev, w.next = nil, nil
	l.n--
	return true
}

type Lease struct {
	manager  *Manager
	class    Class
	bytes    int64
	released atomic.Bool
}

func (l *Lease) Class() Class   { return l.class }
func (l *Lease) Bytes() int64   { return l.bytes }
func (l *Lease) Released() bool { return l.released.Load() }

// Release returns the lease exactly once. Active leases are never reclaimed by
// a budget resize; the scheduler can only reuse bytes after this call.
func (l *Lease) Release() {
	if l == nil || l.manager == nil || !l.released.CompareAndSwap(false, true) {
		return
	}
	l.manager.release(l.class, l.bytes)
}

package scheduler

import (
	"container/heap"
	"time"
)

const priorityDeadline Priority = -1

func (e *Engine) handleSubmit(spec JobSpec) submitResponse {
	if _, exists := e.jobs[spec.ID]; exists {
		e.metrics.metrics.DuplicateSubmissions++
		return submitResponse{err: ErrDuplicateJob}
	}
	now := time.Now()
	job := &jobState{
		spec:        spec,
		status:      jobWaiting,
		done:        make(chan struct{}),
		submittedAt: now,
	}
	e.jobs[spec.ID] = job
	e.metrics.metrics.SubmittedJobs++
	e.enqueue(job, now)
	return submitResponse{done: job.done}
}

func (e *Engine) handleScope(scope InheritanceScope) error {
	if scope < ScopeOff || scope > ScopeAll {
		return ErrInvalidScope
	}
	e.scope = scope
	e.metrics.metrics.ScopeChanges++
	e.refreshAll(time.Now())
	return nil
}

func (e *Engine) enqueue(job *jobState, now time.Time) {
	if job == nil || job.ready != nil || job.status == jobComplete || job.status == jobFailed {
		return
	}
	e.seq++
	job.readySince = now
	job.status = jobWaiting
	item := &readyItem{
		jobID:    job.spec.ID,
		priority: e.effectivePriority(job, now),
		seq:      e.seq,
		index:    -1,
	}
	heap.Push(&e.ready, item)
	job.ready = item
}

func (e *Engine) refresh(job *jobState, now time.Time) {
	if job == nil || job.ready == nil {
		return
	}
	e.ready.update(job.ready, e.effectivePriority(job, now))
}

func (e *Engine) refreshAll(now time.Time) {
	for _, item := range e.ready {
		job := e.jobs[item.jobID]
		if job == nil || job.ready != item {
			continue
		}
		item.priority = e.effectivePriority(job, now)
	}
	heap.Init(&e.ready)
}

func (e *Engine) effectivePriority(job *jobState, now time.Time) Priority {
	priority := job.spec.Priority
	if e.scope != ScopeOff && job.heldLock != "" {
		inherits := e.scope == ScopeAll ||
			(e.scope == ScopeBackground && job.spec.Priority == PriorityLow)
		if inherits {
			if lock := e.locks[job.heldLock]; lock != nil && lock.owner == job.spec.ID {
				for _, waiter := range lock.waiters {
					waiterPriority := e.waiterPriority(waiter, now)
					if waiterPriority < priority {
						priority = waiterPriority
					}
				}
			}
		}
	}
	if job.spec.Priority != PriorityHigh && e.aged(job, now) {
		priority = priorityDeadline
	}
	return priority
}

func (e *Engine) waiterPriority(waiter *lockWaiter, now time.Time) Priority {
	priority := waiter.priority
	if job := e.jobs[waiter.jobID]; job != nil && e.aged(job, now) {
		priority = priorityDeadline
	}
	return priority
}

func (e *Engine) aged(job *jobState, now time.Time) bool {
	if job.readySince.IsZero() {
		return false
	}
	threshold := e.config.LowPriorityDeadline * 4 / 5
	return now.Sub(job.readySince) >= threshold
}

func (e *Engine) dispatch() {
	now := time.Now()
	e.refreshAll(now)
	for e.running < e.config.Workers {
		item := e.ready.peek()
		if item == nil {
			return
		}
		popped := heap.Pop(&e.ready).(*readyItem)
		job := e.jobs[popped.jobID]
		if job == nil || job.ready != popped || job.status != jobWaiting || job.running {
			continue
		}
		if job.stepIndex < 0 || job.stepIndex >= len(job.spec.Steps) {
			job.ready = nil
			e.failJob(job)
			continue
		}

		step := job.spec.Steps[job.stepIndex]
		if step.Lock != "" && job.heldLock == "" {
			lock := e.locks[step.Lock]
			if lock == nil {
				lock = &lockState{}
				e.locks[step.Lock] = lock
			}
			if lock.owner != "" {
				job.ready = nil
				e.seq++
				lock.waiters = append(lock.waiters, &lockWaiter{
					jobID:    job.spec.ID,
					priority: job.spec.Priority,
					seq:      e.seq,
				})
				if holder := e.jobs[lock.owner]; holder != nil {
					e.refresh(holder, now)
				}
				continue
			}
			lock.owner = job.spec.ID
			job.heldLock = step.Lock
		}

		job.ready = nil
		job.status = jobRunning
		job.running = true
		job.runToken++
		e.running++
		e.workCh <- assignment{
			jobID:   job.spec.ID,
			step:    job.stepIndex,
			token:   job.runToken,
			work:    step.Work,
			release: step.Release,
		}
	}
}

func (e *Engine) snapshot() Metrics {
	metrics := e.metrics.metrics
	metrics.Scope = e.scope
	metrics.ActiveWorkers = e.running
	metrics.QueuedJobs = len(e.ready)
	metrics.LockWaiters = 0
	metrics.Locks = make(map[string]string, len(e.locks))
	for name, lock := range e.locks {
		metrics.Locks[name] = lock.owner
		metrics.LockWaiters += len(lock.waiters)
	}
	metrics.InvariantViolationCount = metrics.DuplicateExecutions + metrics.LockOwnershipErrors
	return metrics
}

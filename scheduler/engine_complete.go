package scheduler

import "time"

func (e *Engine) handleCompletion(event completion) {
	job := e.jobs[event.jobID]
	if job == nil || !job.running || job.stepIndex != event.step || job.runToken != event.token {
		e.metrics.metrics.DuplicateExecutions++
		return
	}

	job.running = false
	e.running--
	e.metrics.metrics.ExecutedSteps++
	now := time.Now()
	step := job.spec.Steps[job.stepIndex]
	if step.Release && !e.releaseJobLock(job, now) {
		e.failJob(job)
		return
	}

	job.stepIndex++
	if job.stepIndex >= len(job.spec.Steps) {
		e.completeJob(job, now)
		return
	}
	e.enqueue(job, now)
}

func (e *Engine) releaseJobLock(job *jobState, now time.Time) bool {
	if job.heldLock == "" {
		e.metrics.metrics.LockOwnershipErrors++
		return false
	}
	name := job.heldLock
	lock := e.locks[name]
	if lock == nil || lock.owner != job.spec.ID {
		e.metrics.metrics.LockOwnershipErrors++
		job.heldLock = ""
		return false
	}

	lock.owner = ""
	job.heldLock = ""
	e.grantNext(name, lock, now)
	if lock.owner == "" && len(lock.waiters) == 0 {
		delete(e.locks, name)
	}
	return true
}

func (e *Engine) grantNext(name string, lock *lockState, now time.Time) {
	if lock.owner != "" {
		return
	}
	best := -1
	var bestPriority Priority
	var bestSeq uint64
	for index, waiter := range lock.waiters {
		job := e.jobs[waiter.jobID]
		if job == nil || job.status != jobWaiting || job.heldLock != "" {
			continue
		}
		priority := e.waiterPriority(waiter, now)
		if best < 0 || priority < bestPriority ||
			(priority == bestPriority && waiter.seq < bestSeq) {
			best = index
			bestPriority = priority
			bestSeq = waiter.seq
		}
	}
	if best < 0 {
		return
	}

	waiter := lock.waiters[best]
	lock.waiters = append(lock.waiters[:best], lock.waiters[best+1:]...)
	job := e.jobs[waiter.jobID]
	lock.owner = job.spec.ID
	job.heldLock = name
	e.enqueue(job, now)
}

func (e *Engine) completeJob(job *jobState, now time.Time) {
	if job.status == jobComplete || job.status == jobFailed {
		return
	}
	job.status = jobComplete
	e.metrics.metrics.CompletedJobs++
	if job.spec.Priority == PriorityHigh {
		e.metrics.recordLatency(now.Sub(job.submittedAt))
	}
	close(job.done)
}

func (e *Engine) failJob(job *jobState) {
	if job.status == jobComplete || job.status == jobFailed {
		return
	}
	job.status = jobFailed
	job.running = false
	job.heldLock = ""
	e.metrics.metrics.FailedJobs++
	close(job.done)
}

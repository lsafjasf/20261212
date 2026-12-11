package executor

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	ErrClosed      = errors.New("executor is closed")
	ErrQueueFull   = errors.New("first-round queue is full")
	ErrInvalidTask = errors.New("task must have a Run function")
)

// Task is one first-round unit of work. Failures of Run are compensated by
// retrying the same function on the reserved retry lane.
type Task struct {
	ID          string
	MaxAttempts int
	Run         func(context.Context) error
}

type job struct {
	id          string
	run         func(context.Context) error
	maxAttempts int
	attempts    int
	enqueuedAt  time.Time
	class       slotClass
}

// Executor runs first-round work and bounded, low-priority compensation.
type Executor struct {
	cfg       Config
	budget    *Budget
	res       *reservation
	counters  counters
	firstWait latencyHistogram

	firstQueue  chan *job
	retryQueue  chan *job
	dispatch    chan *job
	release     chan slotClass
	firstNotify chan struct{}
	retryNotify chan struct{}
	delayNotify chan struct{}

	delayedMu  sync.Mutex
	delayed    delayedHeap
	delayedCap int

	baseCtx    context.Context
	baseCancel context.CancelFunc
	stopCh     chan struct{}
	stopOnce   sync.Once
	stateMu    sync.RWMutex
	closed     bool

	workers sync.WaitGroup
	loops   sync.WaitGroup

	pendingMu   sync.Mutex
	pending     int64
	idleWaiters []chan struct{}
}

// New validates cfg and starts the dispatcher, retry timer and workers.
func New(cfg Config) (*Executor, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	baseCtx, baseCancel := context.WithCancel(context.Background())
	e := &Executor{
		cfg:         cfg,
		budget:      newBudget(cfg.Budget),
		res:         newReservation(cfg.Workers, cfg.RetryReserved),
		firstQueue:  make(chan *job, cfg.FirstQueueSize),
		retryQueue:  make(chan *job, cfg.RetryQueueSize),
		dispatch:    make(chan *job, cfg.Workers),
		release:     make(chan slotClass, cfg.Workers),
		firstNotify: make(chan struct{}, 1),
		retryNotify: make(chan struct{}, 1),
		delayNotify: make(chan struct{}, 1),
		delayedCap:  cfg.MaxDelayedRetries,
		baseCtx:     baseCtx,
		baseCancel:  baseCancel,
		stopCh:      make(chan struct{}),
	}
	heap.Init(&e.delayed)

	e.loops.Add(2)
	go e.dispatchLoop()
	go e.delayLoop()

	e.workers.Add(cfg.Workers)
	for i := 0; i < cfg.Workers; i++ {
		go e.worker()
	}
	return e, nil
}

// Submit enqueues a first-round task without blocking. A full queue returns
// ErrQueueFull immediately, which keeps caller latency bounded under overload.
func (e *Executor) Submit(task Task) error {
	if task.Run == nil {
		return ErrInvalidTask
	}
	e.counters.firstSubmitted.Add(1)

	e.stateMu.RLock()
	if e.closed {
		e.stateMu.RUnlock()
		return ErrClosed
	}
	maxAttempts := task.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = e.cfg.MaxAttempts
	}
	j := &job{
		id:          task.ID,
		run:         task.Run,
		maxAttempts: maxAttempts,
		enqueuedAt:  time.Now(),
	}
	e.addPending()
	select {
	case e.firstQueue <- j:
		e.counters.firstAccepted.Add(1)
		e.signal(e.firstNotify)
		e.stateMu.RUnlock()
		return nil
	default:
		e.dropPending()
		e.counters.firstRejected.Add(1)
		e.stateMu.RUnlock()
		return ErrQueueFull
	}
}

func (e *Executor) worker() {
	defer e.workers.Done()
	for {
		select {
		case <-e.stopCh:
			return
		case j := <-e.dispatch:
			e.run(j)
			select {
			case e.release <- j.class:
			case <-e.stopCh:
				return
			}
		}
	}
}

func (e *Executor) dispatchLoop() {
	defer e.loops.Done()
	for {
		if e.dispatchOne() {
			continue
		}
		select {
		case <-e.stopCh:
			return
		case class := <-e.release:
			e.res.release(class)
		case <-e.firstNotify:
		case <-e.retryNotify:
		}
	}
}

func (e *Executor) dispatchOne() bool {
	retryWaiting := len(e.retryQueue) > 0
	if e.res.tryAcquireFirst(retryWaiting) {
		select {
		case j := <-e.firstQueue:
			j.class = firstSlot
			e.dispatch <- j
			return true
		default:
			e.res.release(firstSlot)
		}
	}
	if e.res.tryAcquireRetry() {
		select {
		case j := <-e.retryQueue:
			j.class = retrySlot
			e.dispatch <- j
			return true
		default:
			e.res.release(retrySlot)
		}
	}
	return false
}

func (e *Executor) delayLoop() {
	defer e.loops.Done()
	for {
		e.delayedMu.Lock()
		if len(e.delayed) == 0 {
			e.delayedMu.Unlock()
			select {
			case <-e.stopCh:
				return
			case <-e.delayNotify:
				continue
			}
		}
		due := e.delayed[0].due
		e.delayedMu.Unlock()

		if wait := time.Until(due); wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-timer.C:
			case <-e.delayNotify:
				stopTimer(timer)
			case <-e.stopCh:
				stopTimer(timer)
				return
			}
			continue
		}

		e.delayedMu.Lock()
		if len(e.delayed) == 0 {
			e.delayedMu.Unlock()
			continue
		}
		d := heap.Pop(&e.delayed).(*delayedRetry)
		e.delayedMu.Unlock()
		select {
		case e.retryQueue <- d.job:
			e.signal(e.retryNotify)
		case <-e.stopCh:
			return
		}
	}
}

func stopTimer(timer *time.Timer) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}

func (e *Executor) signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (e *Executor) scheduleRetry(j *job, delay time.Duration) bool {
	e.delayedMu.Lock()
	if len(e.delayed) >= e.delayedCap {
		e.delayedMu.Unlock()
		return false
	}
	heap.Push(&e.delayed, &delayedRetry{job: j, due: time.Now().Add(delay)})
	e.delayedMu.Unlock()
	e.signal(e.delayNotify)
	return true
}

func (e *Executor) addPending() {
	e.pendingMu.Lock()
	e.pending++
	e.pendingMu.Unlock()
}

func (e *Executor) dropPending() {
	e.decrementPending()
}

func (e *Executor) finish() {
	e.decrementPending()
}

func (e *Executor) decrementPending() {
	e.pendingMu.Lock()
	e.pending--
	if e.pending == 0 {
		for _, ch := range e.idleWaiters {
			close(ch)
		}
		e.idleWaiters = nil
	}
	e.pendingMu.Unlock()
}

// WaitIdle waits for all accepted first-round tasks and their compensation to
// reach a terminal state.
func (e *Executor) WaitIdle(ctx context.Context) error {
	e.pendingMu.Lock()
	if e.pending == 0 {
		e.pendingMu.Unlock()
		return nil
	}
	ch := make(chan struct{})
	e.idleWaiters = append(e.idleWaiters, ch)
	e.pendingMu.Unlock()

	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *Executor) markClosed() {
	e.stateMu.Lock()
	e.closed = true
	e.stateMu.Unlock()
}

// Shutdown stops admission, drains accepted work, then stops workers.
func (e *Executor) Shutdown(ctx context.Context) error {
	e.markClosed()
	err := e.WaitIdle(ctx)
	e.stop()
	return err
}

// Close stops admission and workers immediately. In-flight tasks see their
// context canceled and are not guaranteed to settle.
func (e *Executor) Close() {
	e.markClosed()
	e.stop()
}

func (e *Executor) stop() {
	e.stopOnce.Do(func() {
		close(e.stopCh)
		e.baseCancel()
	})
	e.loops.Wait()
	e.workers.Wait()
}

func (e *Executor) delayedLen() int {
	e.delayedMu.Lock()
	defer e.delayedMu.Unlock()
	return len(e.delayed)
}

func (e *Executor) snapshot() Snapshot {
	firstInFlight, retryInFlight := e.res.inFlight()
	firstP50 := e.firstWait.percentile(0.50)
	firstP90 := e.firstWait.percentile(0.90)
	firstP99 := e.firstWait.percentile(0.99)

	recovered := e.counters.retryRecovered.Load()
	exhausted := e.counters.retryExhausted.Load()
	rejected := e.counters.retryRejected.Load()
	dropped := e.counters.retryDropped.Load()
	retryDenom := recovered + exhausted + rejected + dropped
	retryRate := 1.0
	if retryDenom > 0 {
		retryRate = float64(recovered) / float64(retryDenom)
	}

	firstOK := e.counters.firstSucceeded.Load()
	overallDenom := firstOK + recovered +
		e.counters.firstExhausted.Load() + exhausted + rejected + dropped
	overallRate := 0.0
	if overallDenom > 0 {
		overallRate = float64(firstOK+recovered) / float64(overallDenom)
	}

	return Snapshot{
		FirstSubmitted: e.counters.firstSubmitted.Load(),
		FirstAccepted:  e.counters.firstAccepted.Load(),
		FirstRejected:  e.counters.firstRejected.Load(),
		FirstAttempts:  e.counters.firstAttempts.Load(),
		FirstSucceeded: firstOK,
		FirstFailed:    e.counters.firstFailed.Load(),
		FirstExhausted: e.counters.firstExhausted.Load(),
		FirstP50:       firstP50,
		FirstP90:       firstP90,
		FirstP99:       firstP99,
		FirstMax:       time.Duration(e.firstWait.max.Load()),
		FirstAvg:       e.firstWait.average(),

		RetryScheduled:        e.counters.retryScheduled.Load(),
		RetryAttempts:         e.counters.retryAttempts.Load(),
		RetryAttemptSucceeded: e.counters.retryAttemptSucceeded.Load(),
		RetryRecovered:        recovered,
		RetryExhausted:        exhausted,
		RetryRejected:         rejected,
		RetryDropped:          dropped,
		RetrySuccessRate:      retryRate,
		OverallSuccessRate:    overallRate,

		FirstInFlight:  firstInFlight,
		RetryInFlight:  retryInFlight,
		FirstQueueLen:  len(e.firstQueue),
		RetryQueueLen:  len(e.retryQueue),
		DelayedRetries: e.delayedLen(),
		BudgetTokens:   e.budget.Tokens(),
		BudgetMax:      e.cfg.Budget.MaxTokens,
	}
}

// Snapshot returns a point-in-time metrics view.
func (e *Executor) Snapshot() Snapshot {
	return e.snapshot()
}

func (e *Executor) run(j *job) {
	j.attempts++
	attempt := j.attempts
	ctx, cancel := context.WithTimeout(e.baseCtx, e.cfg.AttemptTimeout)
	err := invoke(ctx, j.run)
	cancel()

	if j.class == firstSlot {
		e.counters.firstAttempts.Add(1)
		e.firstWait.observe(time.Since(j.enqueuedAt))
	} else {
		e.counters.retryAttempts.Add(1)
	}

	if err == nil {
		if j.class == firstSlot {
			e.counters.firstSucceeded.Add(1)
			e.budget.OnFirstSuccess()
		} else {
			e.counters.retryAttemptSucceeded.Add(1)
			e.counters.retryRecovered.Add(1)
		}
		e.finish()
		return
	}

	if j.class == firstSlot {
		e.counters.firstFailed.Add(1)
	}
	if attempt >= j.maxAttempts {
		if j.class == firstSlot {
			e.counters.firstExhausted.Add(1)
		} else {
			e.counters.retryExhausted.Add(1)
		}
		e.finish()
		return
	}
	if !e.budget.TryConsume() {
		e.counters.retryRejected.Add(1)
		e.finish()
		return
	}

	delay := jitteredRetryDelay(attempt, e.cfg.BaseRetryDelay, e.cfg.MaxRetryDelay)
	if !e.scheduleRetry(j, delay) {
		e.budget.Refund()
		e.counters.retryDropped.Add(1)
		e.finish()
		return
	}
	e.counters.retryScheduled.Add(1)
}

func invoke(ctx context.Context, fn func(context.Context) error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("task panicked: %v", r)
		}
	}()
	return fn(ctx)
}

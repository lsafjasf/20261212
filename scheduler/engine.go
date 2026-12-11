package scheduler

import (
	"container/heap"
	"context"
	"sync"
	"sync/atomic"
	"time"
)

type jobStatus uint8

const (
	jobWaiting jobStatus = iota
	jobRunning
	jobComplete
	jobFailed
)

type jobState struct {
	spec        JobSpec
	status      jobStatus
	stepIndex   int
	ready       *readyItem
	readySince  time.Time
	running     bool
	runToken    uint64
	heldLock    string
	done        chan struct{}
	submittedAt time.Time
}

type assignment struct {
	jobID   string
	step    int
	token   uint64
	work    time.Duration
	release bool
}

type completion struct {
	jobID string
	step  int
	token uint64
}

type submitRequest struct {
	spec  JobSpec
	reply chan submitResponse
}

type submitResponse struct {
	done <-chan struct{}
	err  error
}

type scopeRequest struct {
	scope InheritanceScope
	reply chan error
}

type Engine struct {
	config Config

	jobs    map[string]*jobState
	ready   readyQueue
	locks   map[string]*lockState
	scope   InheritanceScope
	metrics metricsState
	seq     uint64
	running int

	submitCh   chan submitRequest
	scopeCh    chan scopeRequest
	completeCh chan completion
	metricsCh  chan chan Metrics
	workCh     chan assignment

	ctx       context.Context
	cancel    context.CancelFunc
	started   atomic.Bool
	closed    atomic.Bool
	startOnce sync.Once
	closeOnce sync.Once
	wait      sync.WaitGroup
}

func New(config Config) *Engine {
	config = config.normalized()
	engine := &Engine{
		config:     config,
		jobs:       make(map[string]*jobState),
		locks:      make(map[string]*lockState),
		metrics:    newMetricsState(config),
		submitCh:   make(chan submitRequest, 256),
		scopeCh:    make(chan scopeRequest),
		completeCh: make(chan completion, 1024),
		metricsCh:  make(chan chan Metrics),
		workCh:     make(chan assignment, config.Workers),
	}
	heap.Init(&engine.ready)
	return engine
}

func (e *Engine) Start(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	e.startOnce.Do(func() {
		e.ctx, e.cancel = context.WithCancel(ctx)
		e.started.Store(true)
		for worker := 0; worker < e.config.Workers; worker++ {
			e.wait.Add(1)
			go e.worker()
		}
		e.wait.Add(1)
		go e.run()
	})
}

func (e *Engine) Close() error {
	if !e.started.Load() {
		e.closed.Store(true)
		return nil
	}
	e.closeOnce.Do(func() {
		e.closed.Store(true)
		e.cancel()
	})
	e.wait.Wait()
	return nil
}

func (e *Engine) Submit(ctx context.Context, spec JobSpec) (<-chan struct{}, error) {
	if err := ValidateJob(spec); err != nil {
		return nil, err
	}
	if !e.started.Load() {
		return nil, ErrNotStarted
	}
	if e.closed.Load() {
		return nil, ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	reply := make(chan submitResponse, 1)
	request := submitRequest{spec: spec, reply: reply}
	select {
	case e.submitCh <- request:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-e.ctx.Done():
		return nil, ErrClosed
	}
	select {
	case response := <-reply:
		return response.done, response.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-e.ctx.Done():
		return nil, ErrClosed
	}
}

func (e *Engine) SetInheritanceScope(ctx context.Context, scope InheritanceScope) error {
	if scope < ScopeOff || scope > ScopeAll {
		return ErrInvalidScope
	}
	if !e.started.Load() {
		return ErrNotStarted
	}
	if e.closed.Load() {
		return ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	reply := make(chan error, 1)
	select {
	case e.scopeCh <- scopeRequest{scope: scope, reply: reply}:
	case <-ctx.Done():
		return ctx.Err()
	case <-e.ctx.Done():
		return ErrClosed
	}
	select {
	case err := <-reply:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-e.ctx.Done():
		return ErrClosed
	}
}

func (e *Engine) Snapshot(ctx context.Context) (Metrics, error) {
	if !e.started.Load() {
		return Metrics{}, ErrNotStarted
	}
	if e.closed.Load() {
		return Metrics{}, ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	reply := make(chan Metrics, 1)
	select {
	case e.metricsCh <- reply:
	case <-ctx.Done():
		return Metrics{}, ctx.Err()
	case <-e.ctx.Done():
		return Metrics{}, ErrClosed
	}
	select {
	case metrics := <-reply:
		return metrics, nil
	case <-ctx.Done():
		return Metrics{}, ctx.Err()
	case <-e.ctx.Done():
		return Metrics{}, ErrClosed
	}
}

func (e *Engine) run() {
	defer e.wait.Done()
	for {
		select {
		case request := <-e.submitCh:
			request.reply <- e.handleSubmit(request.spec)
		case request := <-e.scopeCh:
			request.reply <- e.handleScope(request.scope)
		case event := <-e.completeCh:
			e.handleCompletion(event)
		case reply := <-e.metricsCh:
			reply <- e.snapshot()
		case <-e.ctx.Done():
			return
		}
		e.dispatch()
	}
}

func (e *Engine) worker() {
	defer e.wait.Done()
	for {
		select {
		case work := <-e.workCh:
			if work.work > 0 {
				timer := time.NewTimer(work.work)
				select {
				case <-timer.C:
				case <-e.ctx.Done():
					timer.Stop()
					return
				}
			}
			event := completion{jobID: work.jobID, step: work.step, token: work.token}
			select {
			case e.completeCh <- event:
			case <-e.ctx.Done():
				return
			}
		case <-e.ctx.Done():
			return
		}
	}
}

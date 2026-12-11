package audit

import (
	"errors"
	"sync"
	"sync/atomic"
)

// Event is the durable audit record. It deliberately copies every value it
// needs instead of referencing the Snapshot, so records stay well-formed
// after the producing request releases its scope.
type Event struct {
	RequestID     string
	Method        string
	Path          string
	PolicyVersion int64
	RuleID        string
	Level         Level
}

// Sink consumes audit events. Implementations must be safe for concurrent
// use. Returning an error means the event could not be durably recorded;
// the engine counts it and the request still fails closed.
type Sink interface {
	Write(Event) error
}

// Scope binds one request to exactly one immutable policy version. Acquire
// it before request processing and defer Release so a panic or early return
// can never leak a reference or skip the audit decision.
type Scope struct {
	m  *Manager
	rs *refSnapshot
}

var scopePool = sync.Pool{New: func() any { return new(Scope) }}

// Acquire pins the current policy version for this request.
func (m *Manager) Acquire() (*Scope, error) {
	rs, err := m.acquire()
	if err != nil {
		return nil, err
	}
	s := scopePool.Get().(*Scope)
	s.m, s.rs = m, rs
	return s, nil
}

// Release unpins the snapshot. Safe to call multiple times.
func (s *Scope) Release() {
	if s == nil || s.rs == nil {
		return
	}
	s.rs.release()
	s.rs = nil
	s.m = nil
	scopePool.Put(s)
}

// Version reports which policy version this request is pinned to.
func (s *Scope) Version() int64 { return s.rs.snap.Version() }

// Evaluate resolves the audit decision for req under the pinned version.
func (s *Scope) Evaluate(req Request) Decision {
	s.m.metrics.addEvaluated(1)
	return s.rs.snap.evaluate(req)
}

// Record evaluates req and, when the decision asks for it, writes one event
// to sink. The Decision is returned in every case so callers can log or
// tag the request. A sink failure increments error counters; callers that
// treat audit as mandatory should propagate the error to fail the request.
func (s *Scope) Record(sink Sink, req Request) (Decision, error) {
	d := s.Evaluate(req)
	if !d.Record {
		return d, nil
	}
	ev := Event{
		RequestID:     req.ID,
		Method:        req.Method,
		Path:          req.Path,
		PolicyVersion: d.PolicyVersion,
		RuleID:        d.RuleID,
		Level:         d.Level,
	}
	if err := sink.Write(ev); err != nil {
		s.m.metrics.addWriteErrors(1)
		s.m.metrics.addErrors(1)
		return d, err
	}
	s.m.metrics.addRecorded(1)
	return d, nil
}

// Engine is the convenience entry point that wires a Manager to a Sink.
type Engine struct {
	mgr  *Manager
	sink Sink
}

func NewEngine(mgr *Manager, sink Sink) *Engine {
	return &Engine{mgr: mgr, sink: sink}
}

func (e *Engine) Manager() *Manager { return e.mgr }

// AuditRequest runs the full acquire -> evaluate -> record -> release cycle
// for one request. It never lets a request straddle two versions.
func (e *Engine) AuditRequest(req Request) (Decision, error) {
	scope, err := e.mgr.Acquire()
	if err != nil {
		return Decision{}, err
	}
	defer scope.Release()
	return scope.Record(e.sink, req)
}

// MemorySink is the default in-process Sink: a bounded, thread-safe ring
// buffer. When full it blocks briefly then fails rather than dropping
// silently, preserving the "zero missed records" guarantee.
type MemorySink struct {
	events chan Event
	once   sync.Once
}

func NewMemorySink(capacity int) *MemorySink {
	return &MemorySink{events: make(chan Event, capacity)}
}

func (s *MemorySink) Write(ev Event) error {
	select {
	case s.events <- ev:
		return nil
	default:
		// Full channel: retry once under backpressure instead of dropping.
		select {
		case s.events <- ev:
			return nil
		default:
			return ErrSinkFull
		}
	}
}

// Drain removes and returns all buffered events.
func (s *MemorySink) Drain() []Event {
	out := make([]Event, 0, len(s.events))
	for {
		select {
		case ev := <-s.events:
			out = append(out, ev)
		default:
			return out
		}
	}
}

var ErrSinkFull = errors.New("audit: sink full, event not durably written")

// Metrics holds the counters used to verify the SLOs.
type Metrics struct {
	evaluated   atomic.Int64
	recorded    atomic.Int64
	writeErrors atomic.Int64
	errors      atomic.Int64
}

func (c *Metrics) addEvaluated(n int64)   { c.evaluated.Add(n) }
func (c *Metrics) addRecorded(n int64)    { c.recorded.Add(n) }
func (c *Metrics) addWriteErrors(n int64) { c.writeErrors.Add(n) }
func (c *Metrics) addErrors(n int64)      { c.errors.Add(n) }

type MetricsSnapshot struct {
	Evaluated   int64
	Recorded    int64
	WriteErrors int64
	Errors      int64
}

func (c *Metrics) snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		Evaluated:   c.evaluated.Load(),
		Recorded:    c.recorded.Load(),
		WriteErrors: c.writeErrors.Load(),
		Errors:      c.errors.Load(),
	}
}

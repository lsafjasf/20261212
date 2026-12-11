package gate

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrNoCandidate   = errors.New("no candidate version is loaded")
	ErrInvalidPhase  = errors.New("operation is not valid in the current phase")
	ErrCandidateLive = errors.New("candidate version is already active")
)

type Manager struct {
	switcher *Switcher
	cfg      Config

	prodWindow *DurationWindow
	prodTotal  atomic.Uint64
	run        atomic.Pointer[runState]
	queue      chan *shadowJob
	stop       chan struct{}
	workers    sync.WaitGroup
	accepting  atomic.Bool
	closeOnce  sync.Once

	mu             sync.Mutex
	phase          Phase
	candidate      *Version
	rollbackTarget *Snapshot
	lastVerdict    Verdict
	lastRollback   time.Duration
	hadRollback    bool
	nextRunID      uint64

	calMu      sync.Mutex
	calCPU     float64
	calAt      time.Time
	calReq     uint64
	calPerReq  float64
	calSamples uint64
}

func NewManager(stable, candidate *Version, cfg Config) *Manager {
	if stable == nil {
		panic("patchgate: stable version is required")
	}
	cfg = cfg.normalized()
	m := &Manager{
		switcher:   NewSwitcher(stable),
		cfg:        cfg,
		prodWindow: NewDurationWindow(8192),
		queue:      make(chan *shadowJob, cfg.ShadowQueue),
		stop:       make(chan struct{}),
		phase:      PhaseIdle,
		candidate:  candidate,
	}
	for i := 0; i < cfg.ShadowWorkers; i++ {
		m.workers.Add(1)
		go m.shadowWorker()
	}
	go m.calibrateLoop()
	go m.evaluateLoop()
	return m
}

func (m *Manager) Switcher() *Switcher {
	return m.switcher
}

func (m *Manager) StartAcceptance() (*Status, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	switch m.phase {
	case PhaseAccepting, PhaseReady:
		return nil, fmt.Errorf("%w: acceptance is already %s", ErrInvalidPhase, m.phase)
	case PhasePromoted:
		return nil, fmt.Errorf("%w: candidate is already promoted", ErrInvalidPhase)
	}
	if m.candidate == nil {
		return nil, ErrNoCandidate
	}
	active := m.switcher.Current()
	if active.Version.ID == m.candidate.ID && active.Version.Revision == m.candidate.Revision {
		return nil, ErrCandidateLive
	}

	cpuStart, _ := m.cfg.CPUReader.Read()
	prodAtStart := m.prodTotal.Load()
	baselineCPUPerReq := m.cpuBaselinePerRequest()
	m.nextRunID++
	m.rollbackTarget = active
	m.lastVerdict = Verdict{}
	run := newRun(
		m.nextRunID,
		m.candidate,
		m.prodWindow.Percentile(0.99),
		m.prodWindow.Len(),
		baselineCPUPerReq,
		cpuStart,
		prodAtStart,
		m.cfg.SampleRate,
	)
	m.run.Store(run)
	m.accepting.Store(true)
	m.phase = PhaseAccepting
	st := m.statusLocked(time.Now())
	return &st, nil
}

func (m *Manager) Promote() (*Status, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.phase != PhaseReady {
		return nil, fmt.Errorf("%w: acceptance must be ready before promotion (current: %s)",
			ErrInvalidPhase, m.phase)
	}
	if !m.lastVerdict.Pass {
		return nil, fmt.Errorf("%w: latest acceptance verdict is not a pass", ErrInvalidPhase)
	}
	run := m.run.Load()
	if run == nil {
		return nil, errors.New("ready acceptance has no candidate state")
	}
	m.switcher.Activate(run.candidate)
	run.open.Store(false)
	m.accepting.Store(false)
	m.phase = PhasePromoted
	st := m.statusLocked(time.Now())
	return &st, nil
}

func (m *Manager) Rollback() (*Status, time.Duration, error) {
	start := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()

	var target *Snapshot
	if m.rollbackTarget != nil {
		target = m.rollbackTarget
	} else {
		target = m.switcher.Current()
	}
	m.switcher.Activate(target.Version)
	if run := m.run.Load(); run != nil {
		run.open.Store(false)
	}
	m.accepting.Store(false)
	m.lastRollback = time.Since(start)
	m.hadRollback = true
	m.phase = PhaseRolledBack
	st := m.statusLocked(time.Now())
	if m.lastRollback > m.cfg.RollbackDeadline {
		return &st, m.lastRollback, fmt.Errorf(
			"rollback took %s, above %s deadline", m.lastRollback, m.cfg.RollbackDeadline)
	}
	return &st, m.lastRollback, nil
}

func (m *Manager) Status() Status {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.statusLocked(time.Now())
}

func (m *Manager) Config() Config {
	return m.cfg
}

func (m *Manager) Close() {
	m.closeOnce.Do(func() {
		close(m.stop)
		m.workers.Wait()
	})
}

func (m *Manager) evaluateLoop() {
	ticker := time.NewTicker(m.cfg.EvalInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			m.mu.Lock()
			if m.phase == PhaseAccepting {
				m.evaluateLocked(time.Now())
			}
			m.mu.Unlock()
		case <-m.stop:
			return
		}
	}
}

func (m *Manager) calibrateLoop() {
	ticker := time.NewTicker(m.cfg.CalibrationTick)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			m.calibrateCPU()
		case <-m.stop:
			return
		}
	}
}

func (m *Manager) calibrateCPU() {
	cpu, err := m.cfg.CPUReader.Read()
	if err != nil {
		return
	}
	now := time.Now()
	requests := m.prodTotal.Load()

	m.calMu.Lock()
	run := m.run.Load()
	canCalibrate := !m.accepting.Load() || (run != nil && run.calibrating.Load())
	if !m.calAt.IsZero() && canCalibrate {
		deltaCPU := cpu - m.calCPU
		deltaReq := requests - m.calReq
		if deltaCPU > 0 && deltaReq >= 100 {
			perRequest := deltaCPU / float64(deltaReq)
			if m.calSamples > 0 {
				perRequest = 0.7*m.calPerReq + 0.3*perRequest
			}
			m.calPerReq = perRequest
			m.calSamples++
		}
	}
	m.calCPU = cpu
	m.calAt = now
	m.calReq = requests
	baseline := 0.0
	if m.calSamples >= 3 {
		baseline = m.calPerReq
	}
	m.calMu.Unlock()

	if run == nil || !m.accepting.Load() || !run.calibrating.Load() || baseline <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.phase != PhaseAccepting || !run.calibrating.Load() {
		return
	}
	if run.baselineP99 <= 0 {
		run.baselineP99 = run.calLatency.Percentile(0.99)
		run.baselineN = run.calLatency.Len()
	}
	if run.baselineP99 <= 0 {
		return
	}
	run.baselineCPUPerReq = baseline
	run.cpuStart = cpu
	run.prodAtStart = requests
	run.startedAt = now
	run.calibrating.Store(false)
	run.open.Store(true)
}

func (m *Manager) cpuBaselinePerRequest() float64 {
	m.calMu.Lock()
	defer m.calMu.Unlock()
	if m.calSamples >= 3 && m.calPerReq > 0 {
		return m.calPerReq
	}
	return 0
}

func (m *Manager) evaluateLocked(now time.Time) {
	run := m.run.Load()
	if run == nil {
		return
	}
	if !run.open.Load() && !run.calibrating.Load() {
		return
	}
	measurement, verdict := m.measureLocked(run, now)
	m.lastVerdict = verdict
	if run.open.Load() && verdict.Pass {
		run.open.Store(false)
		m.accepting.Store(false)
		m.phase = PhaseReady
		return
	}
	if run.open.Load() && verdict.Rejected {
		run.open.Store(false)
		m.accepting.Store(false)
		m.phase = PhaseFailed
		return
	}
	if m.cfg.Limits.MaxDuration > 0 && measurement.Elapsed > m.cfg.Limits.MaxDuration {
		run.open.Store(false)
		m.accepting.Store(false)
		m.phase = PhaseFailed
		m.lastVerdict.Rejected = true
		m.lastVerdict.Reasons = append(m.lastVerdict.Reasons,
			fmt.Sprintf("acceptance exceeded %s without satisfying all gates", m.cfg.Limits.MaxDuration))
	}
}

func (m *Manager) measureLocked(run *runState, now time.Time) (Measurements, Verdict) {
	elapsed, samples, errors := run.averages(now)
	measurement := Measurements{
		Samples:           samples,
		CandidateFailures: errors,
		BaselineP99:       run.baselineP99,
		StableP99:         run.prodLatency.Percentile(0.99),
		ProductionP99:     run.prodLatency.Percentile(0.99),
		CandidateP99:      run.candLatency.Percentile(0.99),
		Elapsed:           elapsed,
		SamplingFraction:  run.sampleRate,
	}
	prodDelta := m.prodTotal.Load() - run.prodAtStart
	if run.baselineCPUPerReq > 0 && run.cpuStart > 0 && prodDelta >= 100 {
		if cpuNow, err := m.cfg.CPUReader.Read(); err == nil && cpuNow >= run.cpuStart {
			cpuPerRequest := (cpuNow - run.cpuStart) / float64(prodDelta)
			overhead := (cpuPerRequest - run.baselineCPUPerReq) / run.baselineCPUPerReq
			if overhead < 0 {
				overhead = 0
			}
			measurement.CPUOverhead = overhead
			measurement.CPUMeasured = true
		}
	}
	return measurement, Evaluate(measurement, m.cfg.Limits)
}

func (m *Manager) statusLocked(now time.Time) Status {
	active := m.switcher.Current()
	st := Status{
		Phase:              m.phase,
		ActiveVersion:      active.Version.ID,
		ActiveRevision:     active.Version.Revision,
		ActiveGeneration:   active.Generation,
		SamplingFraction:   m.cfg.SampleRate,
		RollbackDeadlineMS: float64(m.cfg.RollbackDeadline) / float64(time.Millisecond),
		RollbackWithinSLA:  true,
	}
	if m.candidate != nil {
		st.CandidateVersion = m.candidate.ID
	}
	if run := m.run.Load(); run != nil {
		measurement, verdict := m.measureLocked(run, now)
		st.AcceptanceID = run.id
		st.StartedAt = run.startedAt
		st.ElapsedMS = float64(measurement.Elapsed) / float64(time.Millisecond)
		st.Samples = measurement.Samples
		st.BusinessErrors = run.candidateErrors.Load()
		st.Panics = run.candidatePanics.Load()
		st.Mismatches = run.mismatches.Load()
		st.DroppedSamples = run.dropped.Load()
		st.ErrorRate = verdict.ErrorRate
		st.MismatchRate = ratio(run.mismatches.Load(), measurement.Samples)
		st.BaselineP99MS = float64(measurement.BaselineP99) / float64(time.Millisecond)
		st.StableP99MS = float64(measurement.StableP99) / float64(time.Millisecond)
		st.ProductionP99MS = float64(measurement.ProductionP99) / float64(time.Millisecond)
		st.CandidateP99MS = float64(measurement.CandidateP99) / float64(time.Millisecond)
		st.ProductionP99Up = verdict.ProductionP99
		st.CandidateP99Up = verdict.CandidateP99
		st.CPUOverhead = measurement.CPUOverhead
		st.CPUMeasured = measurement.CPUMeasured
		st.SamplingFraction = measurement.SamplingFraction
		if m.phase == PhaseAccepting {
			st.Reasons = append([]string(nil), verdict.Reasons...)
		} else {
			st.Reasons = append([]string(nil), m.lastVerdict.Reasons...)
		}
		if run.calibrating.Load() {
			st.Reasons = append(st.Reasons, "calibrating CPU and p99 baselines from production traffic")
		}
		st.CanPromote = m.phase == PhaseReady && m.lastVerdict.Pass
	}
	if m.hadRollback {
		st.LastRollbackMS = float64(m.lastRollback) / float64(time.Millisecond)
		st.RollbackWithinSLA = m.lastRollback <= m.cfg.RollbackDeadline
	}
	return st
}

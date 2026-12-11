package migration

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"vectoridx/internal/vector"
)

var (
	ErrAlreadyRun  = errors.New("migration already started")
	ErrConsistency = errors.New("migration consistency check failed")
)

type mutation struct {
	seq     uint64
	upserts []vector.Point
	deletes []string
}

type Migrator struct {
	source      *vector.MemoryIndex
	destination *vector.ShardedIndex
	router      *Router
	config      Config
	limiter     *byteLimiter

	runMu   sync.Mutex
	running bool

	writeMu sync.Mutex
	state   atomic.Int32

	walMu      sync.Mutex
	wal        []mutation
	nextSeq    uint64
	appliedSeq uint64
}

func NewMigrator(source *vector.MemoryIndex, destination *vector.ShardedIndex, config Config) *Migrator {
	config = config.withDefaults()
	return &Migrator{
		source:      source,
		destination: destination,
		router:      NewRouter(source),
		config:      config,
		limiter:     newByteLimiter(config.backgroundBytesPerSecond()),
	}
}

func (m *Migrator) Router() *Router { return m.router }

func (m *Migrator) State() State { return State(m.state.Load()) }

// Write remains available throughout migration. A write is visible in the
// source immediately and is either captured by the WAL or dual-written.
func (m *Migrator) Write(ctx context.Context, upserts []vector.Point, deletes []string) error {
	if len(upserts) == 0 && len(deletes) == 0 {
		return nil
	}
	m.writeMu.Lock()
	defer m.writeMu.Unlock()

	switch m.State() {
	case StateIdle:
		return m.applyToSource(ctx, upserts, deletes)
	case StateBackfill, StateCatchup:
		if err := m.applyToSource(ctx, upserts, deletes); err != nil {
			return err
		}
		m.appendWAL(upserts, deletes)
		return nil
	case StateDualWrite:
		if err := m.applyToSource(ctx, upserts, deletes); err != nil {
			return err
		}
		return m.applyToDestination(ctx, upserts, deletes)
	case StateComplete:
		return m.applyToDestination(ctx, upserts, deletes)
	default:
		return fmt.Errorf("migration is %s", m.State())
	}
}

func (m *Migrator) applyToSource(ctx context.Context, upserts []vector.Point, deletes []string) error {
	if len(upserts) > 0 {
		if err := m.source.UpsertBatch(ctx, upserts); err != nil {
			return err
		}
	}
	return m.source.DeleteBatch(ctx, deletes)
}

func (m *Migrator) applyToDestination(ctx context.Context, upserts []vector.Point, deletes []string) error {
	if len(upserts) > 0 {
		if err := m.destination.UpsertBatch(ctx, upserts); err != nil {
			return err
		}
	}
	return m.destination.DeleteBatch(ctx, deletes)
}

func (m *Migrator) appendWAL(upserts []vector.Point, deletes []string) {
	copiedPoints := make([]vector.Point, len(upserts))
	for i, point := range upserts {
		copiedPoints[i] = vector.Point{
			ID:      point.ID,
			Vector:  append([]float32(nil), point.Vector...),
			Version: point.Version,
		}
	}
	copiedDeletes := append([]string(nil), deletes...)
	m.walMu.Lock()
	defer m.walMu.Unlock()
	m.nextSeq++
	m.wal = append(m.wal, mutation{
		seq:     m.nextSeq,
		upserts: copiedPoints,
		deletes: copiedDeletes,
	})
}

func (m *Migrator) Run(ctx context.Context) (Report, error) {
	m.runMu.Lock()
	if m.running {
		m.runMu.Unlock()
		return Report{}, ErrAlreadyRun
	}
	m.running = true
	m.runMu.Unlock()
	defer func() {
		m.runMu.Lock()
		m.running = false
		m.runMu.Unlock()
	}()

	// Serialize the Idle -> Backfill transition with writes. Without this
	// barrier a write can observe Idle, race the snapshot, and miss the WAL.
	m.writeMu.Lock()
	startedNow := m.state.CompareAndSwap(int32(StateIdle), int32(StateBackfill))
	m.writeMu.Unlock()
	if !startedNow {
		return Report{}, ErrAlreadyRun
	}
	started := time.Now()
	report := Report{BackgroundBytesPerSecond: m.config.backgroundBytesPerSecond()}
	fail := func(err error) (Report, error) {
		m.state.Store(int32(StateFailed))
		return report, err
	}

	backfillStarted := time.Now()
	snapshot, err := m.source.Snapshot(ctx)
	if err != nil {
		return fail(err)
	}
	report.SourceVectors = len(snapshot)
	if err := m.backfill(ctx, snapshot); err != nil {
		return fail(err)
	}
	report.BackfillDuration = time.Since(backfillStarted)

	m.state.Store(int32(StateCatchup))
	catchupStarted := time.Now()
	if err := m.catchUp(ctx); err != nil {
		return fail(err)
	}
	report.CatchupDuration = time.Since(catchupStarted)

	switchStarted := time.Now()
	m.writeMu.Lock()
	if err := m.replayAvailable(ctx); err != nil {
		m.writeMu.Unlock()
		return fail(err)
	}
	m.state.Store(int32(StateDualWrite))
	m.clearWAL()

	report.DigestEqual = m.source.Digest().Equal(m.destination.Digest())
	diff, duplicates, probes, err := m.verify(ctx)
	report.HitSetDiff = diff
	report.DuplicateResults = duplicates
	report.ProbeQueries = probes
	if err == nil && (!report.DigestEqual || diff != 0 || duplicates != 0) {
		err = fmt.Errorf("%w: digest=%t set_diff=%d duplicates=%d", ErrConsistency, report.DigestEqual, diff, duplicates)
	}
	if err == nil {
		m.router.switchTo("sharded-volume", m.destination)
		m.state.Store(int32(StateComplete))
	} else {
		m.state.Store(int32(StateFailed))
	}
	report.SwitchDuration = time.Since(switchStarted)
	report.DestinationVectors = m.destination.Len()
	m.writeMu.Unlock()
	if err != nil {
		return report, err
	}

	report.TotalDuration = time.Since(started)
	copyDuration := report.BackfillDuration + report.CatchupDuration
	if report.SourceVectors > 0 && copyDuration > 0 {
		report.VectorsPerSecond = float64(report.SourceVectors) / copyDuration.Seconds()
		report.ProjectedBillion = time.Duration(float64(time.Second) * 1e9 / report.VectorsPerSecond)
	}
	return report, nil
}

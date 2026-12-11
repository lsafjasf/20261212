package counter

import (
	"context"
	"sync"
	"time"
)

type State uint8

const (
	ServingSource State = iota
	Migrating
	ServingTarget
)

func (s State) String() string {
	switch s {
	case ServingSource:
		return "serving-source"
	case Migrating:
		return "migrating"
	case ServingTarget:
		return "serving-target"
	default:
		return "unknown"
	}
}

// Gateway is the linearization point for the migration. Operations hold a
// read lock; cutover takes the write lock only for final drain and route flip.
type Gateway struct {
	mu        sync.RWMutex
	migrateMu sync.Mutex
	source    *Store
	target    *Store
	active    *Store
	state     State
}

func NewGateway(source, target *Store) *Gateway {
	return &Gateway{
		source: source,
		target: target,
		active: source,
		state:  ServingSource,
	}
}

func (g *Gateway) Update(update Update) (int64, error) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.active == nil {
		return 0, ErrClosed
	}
	return g.active.Apply(update)
}

func (g *Gateway) Read(key string) (int64, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.active == nil {
		return 0, false
	}
	return g.active.Read(key)
}

func (g *Gateway) State() State {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.state
}

func (g *Gateway) Active() *Store {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.active
}

func (g *Gateway) Migrate(ctx context.Context) (MigrationStats, error) {
	g.migrateMu.Lock()
	defer g.migrateMu.Unlock()

	start := time.Now()
	baseBytes := g.source.BaseBytes()
	g.source.SetMigrationLimit(baseBytes * 12 / 100)
	g.mu.Lock()
	if g.state != ServingSource {
		g.mu.Unlock()
		return MigrationStats{}, ErrNotReady
	}
	g.state = Migrating
	g.mu.Unlock()

	migrator := NewMigrator(g.source, g.target)
	if err := migrator.Snapshot(ctx); err != nil {
		g.restoreSource()
		return migrator.Stats(), err
	}
	if err := migrator.Reconcile(ctx); err != nil {
		g.restoreSource()
		return migrator.Stats(), err
	}

	// The write lock is the fence: no new update can enter either cluster until
	// the final tail, digest check, and route flip are complete.
	switchStart := time.Now()
	g.source.ReleaseBackpressure()
	g.mu.Lock()
	err := migrator.Drain(ctx)
	if err == nil {
		err = migrator.Verify()
	}
	stats := migrator.Stats()
	stats.SwitchDuration = time.Since(switchStart)
	stats.TotalDuration = time.Since(start)
	if err != nil {
		g.state = ServingSource
		g.mu.Unlock()
		g.source.AbortCapture()
		return stats, err
	}
	g.active = g.target
	g.state = ServingTarget
	g.mu.Unlock()
	g.source.AbortCapture()
	return stats, nil
}

func (g *Gateway) restoreSource() {
	g.source.AbortCapture()
	g.mu.Lock()
	g.active = g.source
	g.state = ServingSource
	g.mu.Unlock()
}

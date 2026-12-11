package engine

import (
	"context"
	"sync/atomic"

	"fallbackread/internal/storage"
)

// Config wires the storage device, layout table and lane limits.
type Config struct {
	Device            *storage.Device
	Table             *storage.ExtentTable
	OnlineLanePermits int
	ScanLanePermits   int
}

// Engine executes reads against one volume and owns the runtime read-mode
// switch. The mode is an atomic pointer, so reconfiguration never blocks
// in-flight reads or restarts the process.
type Engine struct {
	device    *storage.Device
	table     *storage.ExtentTable
	scheduler *Scheduler
	counters  counters
	mode      atomic.Pointer[Mode]
}

// New constructs an engine starting in the aligned fast-path mode.
func New(cfg Config) *Engine {
	if cfg.OnlineLanePermits <= 0 {
		cfg.OnlineLanePermits = 8
	}
	if cfg.ScanLanePermits <= 0 {
		cfg.ScanLanePermits = 4
	}
	engine := &Engine{
		device:    cfg.Device,
		table:     cfg.Table,
		scheduler: NewScheduler(cfg.OnlineLanePermits, cfg.ScanLanePermits),
	}
	mode := ModeAligned
	engine.mode.Store(&mode)
	return engine
}

// Mode returns the currently published read strategy.
func (e *Engine) Mode() Mode { return *e.mode.Load() }

// SetMode atomically publishes a new read strategy.
func (e *Engine) SetMode(mode Mode) error {
	next, err := parseMode(mode)
	if err != nil {
		return err
	}
	current := e.Mode()
	if current == next {
		return nil
	}
	e.mode.Store(&next)
	e.counters.modeSwitches.Add(1)
	return nil
}

// ReadOnline serves an interactive small read on the dedicated online lane.
// It never waits for scan capacity. Unsupported extents are served with a
// one-off direct read so online correctness does not depend on scan progress.
func (e *Engine) ReadOnline(ctx context.Context, off, length int64) ([]byte, error) {
	release, err := e.scheduler.AcquireOnline(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	e.counters.onlineReads.Add(1)

	if e.Mode() == ModeAligned && e.table.RangeAligned(off, length) {
		return e.fastRead(ctx, off, length)
	}
	if e.Mode() == ModeAligned {
		e.counters.unsupported.Add(1)
	}
	return e.directRead(ctx, off, length)
}

func (e *Engine) fastRead(ctx context.Context, off, length int64) ([]byte, error) {
	if !e.table.RangeAligned(off, length) {
		return nil, storage.ErrUnsupportedAlignment
	}
	data, err := e.device.PhysicalRead(ctx, off, length, false)
	if err != nil {
		return nil, err
	}
	e.counters.fastPathReads.Add(1)
	return data, nil
}

func (e *Engine) directRead(ctx context.Context, off, length int64) ([]byte, error) {
	data, err := e.device.PhysicalRead(ctx, off, length, true)
	if err != nil {
		return nil, err
	}
	e.counters.directReads.Add(1)
	return data, nil
}

// Snapshot returns a consistent view of engine and device counters.
func (e *Engine) Snapshot() Stats {
	reads, bytes := e.device.PhysicalCounters()
	return e.counters.snapshot(e.Mode(), reads, bytes, e.device.ResidentBytes())
}

// PhysicalCounters exposes cumulative device-level read calls and bytes.
func (e *Engine) PhysicalCounters() (reads, bytes uint64) {
	return e.device.PhysicalCounters()
}

// ResidentBytes exposes the current materialized data footprint.
func (e *Engine) ResidentBytes() int64 { return e.device.ResidentBytes() }

// SimulatedIONanos exposes cumulative simulated device-service time.
func (e *Engine) SimulatedIONanos() int64 { return e.device.SimulatedIONanos() }

package pool

import (
	"errors"
	"fmt"
	"sync/atomic"
	"time"
)

const (
	HeaderSize      = 64
	MaxObjectSize   = 8 << 20
	MaxCommitted    = 576 << 20
	MinCommitted    = 8 << 20
	DefaultWait     = 8 * time.Second
	pageSize        = 4096
	smallClassLimit = 64 << 10
)

var (
	ErrClosed        = errors.New("pool is closed")
	ErrInvalidSize   = errors.New("allocation size must be between 1 byte and 8 MiB")
	ErrReleased      = errors.New("allocation has already been released")
	ErrCapacity      = errors.New("pool capacity is temporarily exhausted")
	ErrInvalidConfig = errors.New("invalid pool configuration")
)

// Zone identifies the quota bucket charged for an allocation.
type Zone uint8

const (
	ZoneSmall Zone = iota
	ZoneLarge
)

func (z Zone) String() string {
	if z == ZoneLarge {
		return "large"
	}
	return "small"
}

// Config controls the active generation and the process-local memory ceiling.
// Capacities are logical admission quotas; CommittedCapacity bounds mapped slab
// memory. Existing generations keep their own quotas after a reconfiguration.
type Config struct {
	SmallCapacity     int64 `json:"small_capacity"`
	LargeCapacity     int64 `json:"large_capacity"`
	SmallThreshold    int   `json:"small_threshold"`
	CommittedCapacity int64 `json:"committed_capacity"`
}

// DefaultConfig keeps enough headroom below the 640 MiB RSS target for the Go
// runtime, goroutine stacks, HTTP buffers and allocator metadata.
func DefaultConfig() Config {
	return Config{
		SmallCapacity:     256 << 20,
		LargeCapacity:     128 << 20,
		SmallThreshold:    smallClassLimit,
		CommittedCapacity: 384 << 20,
	}
}

func (c Config) Validate() error {
	if c.SmallCapacity < 0 || c.LargeCapacity < 0 {
		return fmt.Errorf("%w: capacities must be non-negative", ErrInvalidConfig)
	}
	if c.SmallCapacity+c.LargeCapacity > c.CommittedCapacity {
		return fmt.Errorf("%w: small plus large capacity exceeds committed capacity", ErrInvalidConfig)
	}
	if c.CommittedCapacity < MinCommitted || c.CommittedCapacity > MaxCommitted {
		return fmt.Errorf("%w: committed capacity must be within [%d, %d]", ErrInvalidConfig, MinCommitted, MaxCommitted)
	}
	if c.SmallThreshold < 16 || c.SmallThreshold > MaxObjectSize {
		return fmt.Errorf("%w: small threshold must be within [16, %d]", ErrInvalidConfig, MaxObjectSize)
	}
	return nil
}

// Allocation owns a stable byte slice until Release is called. Reconfiguration
// never relocates or rewrites allocation data.
type Allocation struct {
	Data []byte

	id         uint64
	size       int
	zone       Zone
	classIndex int
	generation uint64
	pool       *Pool
	slab       *slab
	offset     int
	shard      int
	gen        *generation
	released   atomic.Bool
}

func (a *Allocation) ID() uint64         { return a.id }
func (a *Allocation) Size() int          { return a.size }
func (a *Allocation) Zone() Zone         { return a.zone }
func (a *Allocation) Generation() uint64 { return a.generation }

// Release returns the object to its generation and slab. It is safe to call
// more than once; only the first call has an effect.
func (a *Allocation) Release() error {
	if a == nil || a.pool == nil {
		return ErrReleased
	}
	if !a.released.CompareAndSwap(false, true) {
		return ErrReleased
	}
	return a.pool.release(a)
}

// Stats is a consistent snapshot taken while the pool lock is held.
type Stats struct {
	Config           Config `json:"config"`
	ActiveGeneration uint64 `json:"active_generation"`
	GenerationCount  int    `json:"generation_count"`
	LiveBlocks       uint64 `json:"live_blocks"`
	LiveBytes        int64  `json:"live_bytes"`
	SmallLiveBytes   int64  `json:"small_live_bytes"`
	LargeLiveBytes   int64  `json:"large_live_bytes"`
	RetiredLiveBytes int64  `json:"retired_live_bytes"`
	MappedBytes      int64  `json:"mapped_bytes"`
	PeakMappedBytes  int64  `json:"peak_mapped_bytes"`
	SlabCount        int    `json:"slab_count"`
	Allocations      uint64 `json:"allocations"`
	Releases         uint64 `json:"releases"`
	Failures         uint64 `json:"failures"`
	Reconfigurations uint64 `json:"reconfigurations"`
	AllocationWaits  uint64 `json:"allocation_waits"`
}

type generation struct {
	id        uint64
	smallCap  int64
	largeCap  int64
	threshold int
	smallLive atomic.Int64
	largeLive atomic.Int64
	refs      atomic.Int64
}

func (g *generation) live() int64 {
	return g.smallLive.Load() + g.largeLive.Load()
}

package storage

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// ErrMemoryBudget is returned when a new block would push resident data past
// the configured capacity.
var ErrMemoryBudget = errors.New("storage: resident memory budget exhausted")

// DeviceConfig parameterizes the simulated block device.
type DeviceConfig struct {
	Size                int64
	Seed                int64
	Shards              int
	MaxResidentBytes    int64
	AlignedCostPerBlock time.Duration
	DirectCostPerBlock  time.Duration
}

// DefaultDeviceConfig builds a config sized for local acceptance runs.
func DefaultDeviceConfig(size int64) DeviceConfig {
	return DeviceConfig{
		Size:                size,
		Seed:                0x51A17,
		Shards:              16,
		MaxResidentBytes:    320 << 20,
		AlignedCostPerBlock: 100 * time.Microsecond,
		DirectCostPerBlock:  145 * time.Microsecond,
	}
}

type shard struct {
	mu     sync.Mutex
	blocks map[int64][]byte
}

// Device is a sharded, lazily materialized in-memory block device. Physical
// reads charge a simulated latency depending on the path that issued them.
type Device struct {
	cfg      DeviceConfig
	shards   []*shard
	resident atomic.Int64

	physicalReads atomic.Uint64
	physicalBytes atomic.Uint64
	simulatedIO   atomic.Int64
}

// NewDevice constructs a device and validates its configuration.
func NewDevice(cfg DeviceConfig) (*Device, error) {
	if cfg.Size <= 0 || cfg.Size%BlockSize != 0 {
		return nil, ErrBadLayout
	}
	if cfg.Shards <= 0 {
		cfg.Shards = 16
	}
	if cfg.AlignedCostPerBlock <= 0 {
		cfg.AlignedCostPerBlock = 100 * time.Microsecond
	}
	if cfg.DirectCostPerBlock <= 0 {
		cfg.DirectCostPerBlock = 145 * time.Microsecond
	}
	device := &Device{cfg: cfg, shards: make([]*shard, cfg.Shards)}
	for i := range device.shards {
		device.shards[i] = &shard{blocks: make(map[int64][]byte)}
	}
	return device, nil
}

// Size returns the logical volume size.
func (d *Device) Size() int64 { return d.cfg.Size }

// ResidentBytes reports the currently materialized data footprint.
func (d *Device) ResidentBytes() int64 {
	return d.resident.Load()
}

// PhysicalCounters returns cumulative physical read calls and bytes.
func (d *Device) PhysicalCounters() (reads, bytes uint64) {
	return d.physicalReads.Load(), d.physicalBytes.Load()
}

// SimulatedIONanos returns cumulative device-service time charged by the
// block layer. It models what a real device would spend even when the
// in-memory cache means wall-clock work is trivial.
func (d *Device) SimulatedIONanos() int64 { return d.simulatedIO.Load() }

// PhysicalRead serves a half-open byte range from the block layer. The direct
// flag selects the slower universal path cost instead of the fast-path cost.
func (d *Device) PhysicalRead(ctx context.Context, off, length int64, direct bool) ([]byte, error) {
	if off < 0 || length <= 0 || off+length > d.cfg.Size {
		return nil, ErrOutOfRange
	}
	blocks := (length + BlockSize - 1) / BlockSize
	cost := d.cfg.AlignedCostPerBlock
	if direct {
		cost = d.cfg.DirectCostPerBlock
	}
	charge := time.Duration(blocks) * cost
	d.simulatedIO.Add(int64(charge))
	if err := sleep(ctx, 20*time.Microsecond); err != nil {
		return nil, err
	}

	dst := make([]byte, length)
	firstBlock := off / BlockSize
	for block := firstBlock; block < firstBlock+blocks; block++ {
		data, err := d.materialize(block)
		if err != nil {
			return nil, err
		}
		blockOff := block * BlockSize
		start := off - blockOff
		if start < 0 {
			start = 0
		}
		end := int64(BlockSize)
		if remaining := off + length - blockOff; remaining < end {
			end = remaining
		}
		copy(dst[blockOff+start-off:blockOff+end-off], data[start:end])
	}
	d.physicalReads.Add(1)
	d.physicalBytes.Add(uint64(length))
	return dst, nil
}

func (d *Device) materialize(block int64) ([]byte, error) {
	shard := d.shards[int(uint64(block)%uint64(d.cfg.Shards))]
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if data, ok := shard.blocks[block]; ok {
		return data, nil
	}
	if d.resident.Load()+BlockSize > d.cfg.MaxResidentBytes {
		return nil, ErrMemoryBudget
	}
	data := make([]byte, BlockSize)
	Pattern(d.cfg.Seed, block*BlockSize, data)
	shard.blocks[block] = data
	d.resident.Add(BlockSize)
	return data, nil
}

func sleep(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

package guard

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"

	"tierguard/internal/catalog"
)

var (
	ErrClosed      = errors.New("guard is closed")
	ErrMemoryLimit = errors.New("catalog metadata exceeds memory limit")
	ErrBlockSize   = errors.New("file block size exceeds guard block size")
)

type File struct {
	id    uint64
	path  string
	tier  atomic.Uint32
	index *catalog.Index
	data  *os.File
}

func (file *File) Path() string {
	return file.path
}

func (file *File) Tier() Tier {
	return Tier(file.tier.Load())
}

func (file *File) BlockCount() int {
	return file.index.BlockCount()
}

func (file *File) Size() int64 {
	return file.index.FileSize
}

type Guard struct {
	cfg          Config
	cache        *blockCache
	budget       *budget
	counters     counters
	hotCoverage  atomic.Uint64
	coldCoverage atomic.Uint64

	filesMu       sync.RWMutex
	files         map[string]*File
	metadataBytes int64
	metadataLimit int64
	nextFileID    atomic.Uint64

	lifecycleMu sync.Mutex
	closed      bool
	scrubs      sync.WaitGroup
	tasks       chan scrubTask
	workers     sync.WaitGroup
	shutdown    chan struct{}
	closeOnce   sync.Once
}

func New(cfg Config) (*Guard, error) {
	normalized, err := cfg.normalized()
	if err != nil {
		return nil, err
	}
	guard := &Guard{
		cfg:           normalized,
		cache:         newBlockCache(normalized.CacheBytes, 16),
		budget:        newBudget(normalized.IOBudgetBytesPerSecond, normalized.IOBurstBytes, nil),
		files:         make(map[string]*File),
		metadataLimit: normalized.MemoryLimit - normalized.CacheBytes - int64(normalized.ScrubWorkers*normalized.BlockSize),
		tasks:         make(chan scrubTask, normalized.ScrubWorkers*2),
		shutdown:      make(chan struct{}),
	}
	if guard.metadataLimit < 0 {
		return nil, fmt.Errorf("memory limit leaves no catalog budget")
	}
	guard.budget.stats = &guard.counters
	guard.hotCoverage.Store(math.Float64bits(normalized.HotCoverage))
	guard.coldCoverage.Store(math.Float64bits(normalized.ColdCoverage))
	guard.workers.Add(normalized.ScrubWorkers)
	for range normalized.ScrubWorkers {
		go guard.scrubWorker()
	}
	return guard, nil
}

func (guard *Guard) Config() Config {
	return guard.cfg
}

// Register opens a data file plus its .tvg sidecar. All data files registered
// with one Guard must use a block size no larger than Config.BlockSize.
func (guard *Guard) Register(path string, tier Tier) (*File, error) {
	if tier != Hot && tier != Cold {
		return nil, fmt.Errorf("unknown tier %d", tier)
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve path: %w", err)
	}
	guard.lifecycleMu.Lock()
	if guard.closed {
		guard.lifecycleMu.Unlock()
		return nil, ErrClosed
	}
	defer guard.lifecycleMu.Unlock()
	index, err := catalog.Load(absolute, guard.metadataLimit)
	if err != nil {
		if errors.Is(err, catalog.ErrMetadataLimit) {
			return nil, fmt.Errorf("%w: %v", ErrMemoryLimit, err)
		}
		return nil, err
	}
	if index.BlockSize > guard.cfg.BlockSize {
		return nil, fmt.Errorf("%w: file %d, guard %d", ErrBlockSize, index.BlockSize, guard.cfg.BlockSize)
	}
	data, err := os.Open(absolute)
	if err != nil {
		return nil, fmt.Errorf("open data file: %w", err)
	}

	guard.filesMu.Lock()
	defer guard.filesMu.Unlock()
	if existing, ok := guard.files[absolute]; ok {
		data.Close()
		existing.tier.Store(uint32(tier))
		return existing, nil
	}
	if guard.metadataBytes+index.MemoryBytes() > guard.metadataLimit {
		data.Close()
		return nil, fmt.Errorf("%w: need %d, have %d", ErrMemoryLimit,
			index.MemoryBytes(), guard.metadataLimit-guard.metadataBytes)
	}
	file := &File{
		id:    guard.nextFileID.Add(1),
		path:  absolute,
		index: index,
		data:  data,
	}
	file.tier.Store(uint32(tier))
	guard.files[absolute] = file
	guard.metadataBytes += index.MemoryBytes()
	return file, nil
}

func (guard *Guard) Files(tier Tier) []*File {
	guard.filesMu.RLock()
	files := make([]*File, 0, len(guard.files))
	for _, file := range guard.files {
		if file.Tier() == tier {
			files = append(files, file)
		}
	}
	guard.filesMu.RUnlock()
	sort.Slice(files, func(left, right int) bool {
		return files[left].path < files[right].path
	})
	return files
}

func (guard *Guard) SetCoverage(tier Tier, coverage float64) error {
	if err := validateCoverage(coverage); err != nil {
		return err
	}
	bits := math.Float64bits(coverage)
	switch tier {
	case Hot:
		guard.hotCoverage.Store(bits)
	case Cold:
		guard.coldCoverage.Store(bits)
	default:
		return fmt.Errorf("unknown tier %d", tier)
	}
	return nil
}

func (guard *Guard) Coverage(tier Tier) float64 {
	switch tier {
	case Hot:
		return math.Float64frombits(guard.hotCoverage.Load())
	case Cold:
		return math.Float64frombits(guard.coldCoverage.Load())
	default:
		return 0
	}
}

func (guard *Guard) Stats() Stats {
	stats := guard.counters.snapshot()
	stats.CacheHits = guard.cache.hits.Load()
	stats.CacheMisses = guard.cache.misses.Load()
	stats.CacheResident = guard.cache.residentBytes()
	stats.MemoryLimit = guard.cfg.MemoryLimit
	stats.HotCoverage = guard.Coverage(Hot)
	stats.ColdCoverage = guard.Coverage(Cold)
	guard.filesMu.RLock()
	stats.RegisteredFiles = len(guard.files)
	stats.MetadataBytes = guard.metadataBytes
	guard.filesMu.RUnlock()
	return stats
}

func (guard *Guard) isClosed() bool {
	guard.lifecycleMu.Lock()
	defer guard.lifecycleMu.Unlock()
	return guard.closed
}

func (guard *Guard) beginScrub() error {
	guard.lifecycleMu.Lock()
	defer guard.lifecycleMu.Unlock()
	if guard.closed {
		return ErrClosed
	}
	guard.scrubs.Add(1)
	return nil
}

func (guard *Guard) Close() error {
	guard.closeOnce.Do(func() {
		guard.lifecycleMu.Lock()
		guard.closed = true
		guard.lifecycleMu.Unlock()
		guard.scrubs.Wait()
		close(guard.tasks)
		guard.workers.Wait()

		guard.filesMu.Lock()
		for _, file := range guard.files {
			file.data.Close()
		}
		guard.files = make(map[string]*File)
		guard.filesMu.Unlock()
		close(guard.shutdown)
	})
	<-guard.shutdown
	return nil
}

func (guard *Guard) ScrubTier(ctx context.Context, tier Tier, seed uint64) (ScanResult, error) {
	return guard.Scrub(ctx, guard.Files(tier), tier, seed)
}

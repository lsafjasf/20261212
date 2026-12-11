package snapstore

import "time"

const (
	DefaultBlockSize       = 4096
	DefaultReclaimBatch    = 32
	DefaultReclaimDelay    = 5 * time.Millisecond
	DefaultObserverTimeout = 5 * time.Second
	DefaultCleanupDeadline = 6 * time.Minute
	DefaultCatalogFile     = "catalog.log"
	DefaultBlocksDirectory = "blocks"
)

// Config controls durability, retention and background reclamation.
type Config struct {
	Root string

	BlockSize  int
	SyncWrites bool

	ReclaimBatchSize  int
	ReclaimBatchDelay time.Duration
	ObserverTimeout   time.Duration
	CleanupDeadline   time.Duration

	// DisableAutoReclaim is useful for deterministic acceptance runs. Production
	// callers normally leave it false so retirement starts reclaiming promptly.
	DisableAutoReclaim bool
}

func DefaultConfig(root string) Config {
	return Config{
		Root:              root,
		BlockSize:         DefaultBlockSize,
		SyncWrites:        true,
		ReclaimBatchSize:  DefaultReclaimBatch,
		ReclaimBatchDelay: DefaultReclaimDelay,
		ObserverTimeout:   DefaultObserverTimeout,
		CleanupDeadline:   DefaultCleanupDeadline,
	}
}

func (c Config) normalized() Config {
	if c.BlockSize <= 0 {
		c.BlockSize = DefaultBlockSize
	}
	if c.ReclaimBatchSize <= 0 {
		c.ReclaimBatchSize = DefaultReclaimBatch
	}
	if c.ReclaimBatchDelay < 0 {
		c.ReclaimBatchDelay = 0
	}
	if c.ObserverTimeout <= 0 {
		c.ObserverTimeout = DefaultObserverTimeout
	}
	if c.CleanupDeadline <= 0 {
		c.CleanupDeadline = DefaultCleanupDeadline
	}
	return c
}

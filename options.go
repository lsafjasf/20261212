package stagedlsm

import "time"

const (
	// DefaultRecoveryMemory is the hard budget for extra memory retained by
	// the replay suffix.
	DefaultRecoveryMemory  = int64(256 << 20)
	defaultBatchBytes      = int64(2 << 20)
	defaultBatchEntries    = 4096
	defaultMaxRecordBytes  = 64 << 20
	defaultCheckpointBytes = int64(8 << 20)
)

// Options controls durability and recovery behavior.
type Options struct {
	// DisableFSync is useful for benchmarks. Production callers should leave
	// it false so a successful write is durable before its watermark advances.
	DisableFSync bool

	// RecoveryBatchBytes and RecoveryBatchEntries bound the amount of suffix
	// data installed into the readable snapshot at once.
	RecoveryBatchBytes   int64
	RecoveryBatchEntries int

	// MaxRecoveryMemory caps the estimated extra heap retained by recovered
	// WAL records. Zero uses DefaultRecoveryMemory.
	MaxRecoveryMemory int64

	// CheckpointWALBytes triggers an automatic checkpoint after a WAL grows
	// beyond this size. This bounds abnormal-restart replay work.
	CheckpointWALBytes int64

	// MaxRecordBytes protects recovery from attacker-controlled allocations.
	MaxRecordBytes int

	// PromotionDelay leaves a deterministic gap between publishing the readable
	// frontier and opening the write frontier. It is capped at 3 seconds.
	PromotionDelay time.Duration

	// OnRecoveryProgress runs after each atomically published recovery batch.
	// It may block recovery intentionally, for example to attach a debugger or
	// to drive a test that observes the read-only bypass window.
	OnRecoveryProgress func(RecoveryProgress)
}

func (o Options) withDefaults() Options {
	if o.RecoveryBatchBytes <= 0 {
		o.RecoveryBatchBytes = defaultBatchBytes
	}
	if o.RecoveryBatchEntries <= 0 {
		o.RecoveryBatchEntries = defaultBatchEntries
	}
	if o.MaxRecoveryMemory <= 0 {
		o.MaxRecoveryMemory = DefaultRecoveryMemory
	}
	if o.CheckpointWALBytes <= 0 {
		o.CheckpointWALBytes = defaultCheckpointBytes
	}
	if o.MaxRecordBytes <= 0 {
		o.MaxRecordBytes = defaultMaxRecordBytes
	}
	if o.PromotionDelay < 0 {
		o.PromotionDelay = 0
	}
	if o.PromotionDelay > 3*time.Second {
		o.PromotionDelay = 3 * time.Second
	}
	return o
}

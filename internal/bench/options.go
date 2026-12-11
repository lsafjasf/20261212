package bench

import (
	"encoding/json"
	"time"

	"snapshotreclaim/internal/snapstore"
)

func (o Options) MarshalJSON() ([]byte, error) {
	view := struct {
		WorkDir                string  `json:"workdir"`
		SnapshotCount          int     `json:"snapshot_count"`
		BlocksPerSnapshot      int     `json:"blocks_per_snapshot"`
		BlockBytes             int     `json:"block_bytes"`
		ActiveKeyCount         int     `json:"active_key_count"`
		ReaderCount            int     `json:"reader_count"`
		BaselineSeconds        float64 `json:"baseline_seconds"`
		BatchSize              int     `json:"batch_size"`
		BatchDelaySeconds      float64 `json:"batch_delay_seconds"`
		ObserverTimeoutSeconds float64 `json:"observer_timeout_seconds"`
		DeadlineSeconds        float64 `json:"deadline_seconds"`
		P95LimitMS             float64 `json:"p95_limit_ms"`
		ReclaimRatioLimit      float64 `json:"reclaim_ratio_limit"`
		BackgroundRatioLimit   float64 `json:"background_ratio_limit"`
		SyncWrites             bool    `json:"sync_writes"`
		KeepWorkdir            bool    `json:"keep_workdir"`
		Seed                   int64   `json:"seed"`
	}{
		WorkDir:                o.WorkDir,
		SnapshotCount:          o.SnapshotCount,
		BlocksPerSnapshot:      o.BlocksPerSnapshot,
		BlockBytes:             o.BlockBytes,
		ActiveKeyCount:         o.ActiveKeyCount,
		ReaderCount:            o.ReaderCount,
		BaselineSeconds:        o.BaselineSeconds,
		BatchSize:              o.BatchSize,
		BatchDelaySeconds:      o.BatchDelay.Seconds(),
		ObserverTimeoutSeconds: o.ObserverTimeout.Seconds(),
		DeadlineSeconds:        o.Deadline.Seconds(),
		P95LimitMS:             o.P95LimitMS,
		ReclaimRatioLimit:      o.ReclaimRatioLimit,
		BackgroundRatioLimit:   o.BackgroundRatioLimit,
		SyncWrites:             o.SyncWrites,
		KeepWorkdir:            o.KeepWorkdir,
		Seed:                   o.Seed,
	}
	return json.Marshal(view)
}

type Options struct {
	WorkDir string `json:"workdir"`

	SnapshotCount     int `json:"snapshot_count"`
	BlocksPerSnapshot int `json:"blocks_per_snapshot"`
	BlockBytes        int `json:"block_bytes"`
	ActiveKeyCount    int `json:"active_key_count"`
	ReaderCount       int `json:"reader_count"`

	BaselineSeconds      float64       `json:"baseline_seconds"`
	BatchSize            int           `json:"batch_size"`
	BatchDelay           time.Duration `json:"batch_delay_seconds"`
	ObserverTimeout      time.Duration `json:"observer_timeout_seconds"`
	Deadline             time.Duration `json:"deadline_seconds"`
	P95LimitMS           float64       `json:"p95_limit_ms"`
	ReclaimRatioLimit    float64       `json:"reclaim_ratio_limit"`
	BackgroundRatioLimit float64       `json:"background_ratio_limit"`

	SyncWrites  bool   `json:"sync_writes"`
	KeepWorkdir bool   `json:"keep_workdir"`
	Seed        int64  `json:"seed"`
	ReportPath  string `json:"-"`
}

func DefaultOptions() Options {
	return Options{
		SnapshotCount:        1000,
		BlocksPerSnapshot:    4,
		BlockBytes:           snapstore.DefaultBlockSize,
		ActiveKeyCount:       32,
		ReaderCount:          4,
		BaselineSeconds:      2,
		BatchSize:            snapstore.DefaultReclaimBatch,
		BatchDelay:           snapstore.DefaultReclaimDelay,
		ObserverTimeout:      snapstore.DefaultObserverTimeout,
		Deadline:             snapstore.DefaultCleanupDeadline,
		P95LimitMS:           140,
		ReclaimRatioLimit:    0.95,
		BackgroundRatioLimit: 0.65,
		SyncWrites:           true,
		Seed:                 20261212,
	}
}

func (o Options) normalized() Options {
	def := DefaultOptions()
	if o.SnapshotCount <= 0 {
		o.SnapshotCount = def.SnapshotCount
	}
	if o.BlocksPerSnapshot <= 0 {
		o.BlocksPerSnapshot = def.BlocksPerSnapshot
	}
	if o.BlockBytes <= 0 {
		o.BlockBytes = def.BlockBytes
	}
	if o.ActiveKeyCount <= 0 {
		o.ActiveKeyCount = def.ActiveKeyCount
	}
	if o.ReaderCount <= 0 {
		o.ReaderCount = def.ReaderCount
	}
	if o.BaselineSeconds <= 0 {
		o.BaselineSeconds = def.BaselineSeconds
	}
	if o.BatchSize <= 0 {
		o.BatchSize = def.BatchSize
	}
	if o.BatchDelay < 0 {
		o.BatchDelay = def.BatchDelay
	}
	if o.ObserverTimeout <= 0 {
		o.ObserverTimeout = def.ObserverTimeout
	}
	if o.Deadline <= 0 {
		o.Deadline = def.Deadline
	}
	if o.P95LimitMS <= 0 {
		o.P95LimitMS = def.P95LimitMS
	}
	if o.ReclaimRatioLimit <= 0 {
		o.ReclaimRatioLimit = def.ReclaimRatioLimit
	}
	if o.BackgroundRatioLimit <= 0 {
		o.BackgroundRatioLimit = def.BackgroundRatioLimit
	}
	return o
}

type Check struct {
	Passed bool `json:"passed"`
	Detail any  `json:"detail"`
}

type Latency struct {
	Count  int     `json:"count"`
	P50MS  float64 `json:"p50_ms"`
	P95MS  float64 `json:"p95_ms"`
	P99MS  float64 `json:"p99_ms"`
	MaxMS  float64 `json:"max_ms"`
	MeanMS float64 `json:"mean_ms"`
}

type Throughput struct {
	ElapsedSeconds     float64 `json:"elapsed_seconds"`
	Cycles             int64   `json:"cycles"`
	OpsPerSecond       float64 `json:"ops_per_second"`
	BytesPerSecond     float64 `json:"bytes_per_second"`
	MegaBytesPerSecond float64 `json:"megabytes_per_second"`
}

type SpaceMetrics struct {
	ActiveLogicalBytes    int64   `json:"active_logical_bytes"`
	EligibleSnapshotBytes int64   `json:"eligible_snapshot_bytes"`
	InitialBlockBytes     int64   `json:"initial_block_bytes"`
	FinalBlockBytes       int64   `json:"final_block_bytes_after_main_cleanup"`
	FreedBlockBytes       int64   `json:"freed_block_bytes"`
	ReclaimRatio          float64 `json:"reclaim_ratio"`
}

type Metrics struct {
	WallElapsedSeconds       float64                `json:"wall_elapsed_seconds"`
	SetupElapsedSeconds      float64                `json:"setup_elapsed_seconds"`
	ExitElapsedSeconds       float64                `json:"exit_elapsed_seconds"`
	CleanupElapsedSeconds    float64                `json:"cleanup_elapsed_seconds"`
	SnapshotCount            int                    `json:"snapshot_count"`
	ReadSamplesDuringCleanup int                    `json:"read_samples_during_cleanup"`
	ReadLatency              Latency                `json:"read_latency_during_cleanup_ms"`
	BackgroundBaseline       Throughput             `json:"background_baseline"`
	BackgroundDuringCleanup  Throughput             `json:"background_during_cleanup"`
	BackgroundOpsRatio       float64                `json:"background_ops_ratio"`
	BackgroundDropRatio      float64                `json:"background_drop_ratio"`
	Space                    SpaceMetrics           `json:"space"`
	ReclaimerTotals          snapstore.ReclaimStats `json:"reclaimer_totals"`
	StoreStatsBeforeClose    snapstore.StoreStats   `json:"store_stats_before_close"`
}

type Report struct {
	OK      bool             `json:"ok"`
	Options Options          `json:"options"`
	Checks  map[string]Check `json:"checks"`
	Metrics Metrics          `json:"metrics"`
}

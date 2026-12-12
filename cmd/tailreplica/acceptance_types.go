package main

import (
	"fmt"
	"os"
	"time"
)

type acceptanceConfig struct {
	WorkDir             string        `json:"work_dir"`
	Quick               bool          `json:"quick"`
	TailTransactions    int           `json:"tail_transactions"`
	TailRecords         int           `json:"tail_records"`
	TailPayloadBytes    int           `json:"tail_payload_bytes"`
	TailWriteInterval   time.Duration `json:"tail_write_interval"`
	ScanInterval        time.Duration `json:"scan_interval"`
	CatchupTransactions int           `json:"catchup_transactions"`
	CatchupRecords      int           `json:"catchup_records"`
	CatchupPayloadBytes int           `json:"catchup_payload_bytes"`
	MemoryLimitBytes    int64         `json:"memory_limit_bytes"`
	TailLimit           time.Duration `json:"tail_limit"`
	ThroughputRatioMin  float64       `json:"throughput_ratio_min"`
	Output              string        `json:"output"`
	Timeout             time.Duration `json:"timeout"`
}

type tailReport struct {
	WriterTransactions      int     `json:"writer_transactions"`
	ObservedTransactions    int     `json:"observed_transactions"`
	ExpectedLSNs            int     `json:"expected_lsns"`
	ObservedLSNs            int     `json:"observed_lsns"`
	DuplicateLSNs           int     `json:"duplicate_lsns"`
	MissingLSNs             int     `json:"missing_lsns"`
	OutOfOrderLSNs          int     `json:"out_of_order_lsns"`
	HalfTransactionsVisible int     `json:"half_transactions_visible"`
	PrefixSnapshots         int     `json:"prefix_snapshots"`
	SnapshotErrors          int     `json:"snapshot_errors"`
	LagSamples              int     `json:"lag_samples"`
	LagP50MS                float64 `json:"lag_p50_ms"`
	LagP95MS                float64 `json:"lag_p95_ms"`
	LagP99MS                float64 `json:"lag_p99_ms"`
	LagMaxMS                float64 `json:"lag_max_ms"`
	CLIStateScanOK          bool    `json:"cli_state_scan_ok"`
	ReplicaCopiedPrefix     bool    `json:"replica_copied_prefix"`
}

type catchupReport struct {
	SourceBytes              int64   `json:"source_bytes"`
	BaselineElapsedMS        float64 `json:"baseline_elapsed_ms"`
	BaselineThroughputMiB    float64 `json:"baseline_throughput_mib_s"`
	ReplicaElapsedMS         float64 `json:"replica_elapsed_ms"`
	ReplicaWallMS            float64 `json:"replica_wall_ms"`
	ReplicaThroughputMiB     float64 `json:"replica_throughput_mib_s"`
	ReplicaWallThroughputMiB float64 `json:"replica_wall_throughput_mib_s"`
	ThroughputRatio          float64 `json:"throughput_ratio"`
	AppliedTransactions      int     `json:"replica_applied_transactions"`
	DuplicateLSNs            int     `json:"replica_duplicate_lsns"`
	RSSPeakMiB               float64 `json:"replica_rss_peak_mib"`
	RSSCurrentMiB            float64 `json:"replica_rss_current_mib"`
	RestartApplied           int     `json:"restart_applied_transactions"`
	RestartDuplicateLSNs     int     `json:"restart_duplicate_lsns"`
	LogMatchesSource         bool    `json:"replica_log_matches_source"`
}

type acceptanceCheck struct {
	Name     string  `json:"name"`
	Pass     bool    `json:"pass"`
	Actual   float64 `json:"actual"`
	Limit    float64 `json:"limit"`
	Operator string  `json:"operator"`
	Unit     string  `json:"unit"`
	Detail   string  `json:"detail"`
}

type acceptanceReport struct {
	Pass       bool              `json:"pass"`
	StartedAt  time.Time         `json:"started_at"`
	FinishedAt time.Time         `json:"finished_at"`
	Config     acceptanceConfig  `json:"config"`
	Tail       tailReport        `json:"tail"`
	Catchup    catchupReport     `json:"catchup"`
	Checks     []acceptanceCheck `json:"checks"`
}

func runAcceptance(args []string) error {
	cfg, err := parseAcceptanceConfig(args)
	if err != nil {
		return err
	}
	report, err := executeAcceptance(cfg)
	if err != nil {
		return err
	}
	if cfg.Output != "" {
		if err := writeSummary(cfg.Output, report); err != nil {
			return err
		}
	}
	printAcceptance(report)
	if !report.Pass {
		return fmt.Errorf("acceptance contract checks failed")
	}
	return nil
}

func parseAcceptanceConfig(args []string) (acceptanceConfig, error) {
	cfg := acceptanceConfig{}
	fs := newFlagSet("acceptance")
	fs.BoolVar(&cfg.Quick, "quick", false, "use the quick workload")
	fs.StringVar(&cfg.WorkDir, "workdir", "", "working directory")
	fs.StringVar(&cfg.Output, "output", "artifacts/acceptance-quick.json", "JSON report path")
	fs.DurationVar(&cfg.Timeout, "timeout", 2*time.Minute, "overall timeout")
	fs.IntVar(&cfg.TailTransactions, "tail-transactions", 900, "tail phase transaction count")
	fs.IntVar(&cfg.CatchupTransactions, "catchup-transactions", 50000, "catch-up transaction count")
	if err := fs.Parse(args); err != nil {
		return cfg, err
	}
	if cfg.WorkDir == "" {
		cfg.WorkDir = fmt.Sprintf(".acceptance-%d", time.Now().UnixNano())
	}
	interval := time.Millisecond
	scanInterval := 5 * time.Millisecond
	if !cfg.Quick {
		cfg.TailTransactions = 5000
		cfg.CatchupTransactions = 50000
		interval = 250 * time.Microsecond
		scanInterval = 2 * time.Millisecond
	}
	cfg.TailRecords = 4
	cfg.TailPayloadBytes = 256
	cfg.TailWriteInterval = interval
	cfg.ScanInterval = scanInterval
	cfg.CatchupRecords = 4
	cfg.CatchupPayloadBytes = 256
	cfg.MemoryLimitBytes = 384 << 20
	cfg.TailLimit = 2 * time.Second
	cfg.ThroughputRatioMin = 0.70
	if err := os.MkdirAll(cfg.WorkDir, 0o755); err != nil {
		return cfg, err
	}
	return cfg, nil
}

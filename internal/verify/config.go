// Package verify exercises generation takeover with real worker processes and
// SIGKILL. All reported numbers come from observed process, file and WAL data.
package verify

import "time"

// Config controls the acceptance run.
type Config struct {
	Root          string
	BinPath       string
	Kills         int
	BaselineTasks int
	ChaosTasks    int
	TaskCost      time.Duration
	KillHold      time.Duration
	KillTasks     int
	ReadyTimeout  time.Duration
	RecoveryLimit time.Duration
	WriteWorkers  int
	WritePayload  int
	DrainRatioMin float64
	WriteRatioMin float64
	JSONOut       string
	MarkdownOut   string
}

// Defaults fills the gates and workload used by `make verify`.
func (c *Config) Defaults() {
	if c.Root == "" {
		c.Root = "artifacts/run"
	}
	if c.BinPath == "" {
		c.BinPath = "bin/lsm-takeover"
	}
	if c.Kills == 0 {
		c.Kills = 100
	}
	if c.BaselineTasks == 0 {
		c.BaselineTasks = 600
	}
	if c.ChaosTasks == 0 {
		c.ChaosTasks = 3000
	}
	if c.TaskCost == 0 {
		c.TaskCost = 5 * time.Millisecond
	}
	if c.KillTasks == 0 {
		c.KillTasks = 24
	}
	if c.ReadyTimeout == 0 {
		c.ReadyTimeout = 5 * time.Second
	}
	if c.RecoveryLimit == 0 {
		c.RecoveryLimit = 20 * time.Second
	}
	if c.WriteWorkers == 0 {
		c.WriteWorkers = 6
	}
	if c.WritePayload == 0 {
		c.WritePayload = 48
	}
	if c.DrainRatioMin == 0 {
		c.DrainRatioMin = 0.80
	}
	if c.WriteRatioMin == 0 {
		c.WriteRatioMin = 0.70
	}
	if c.JSONOut == "" {
		c.JSONOut = "artifacts/verification.json"
	}
	if c.MarkdownOut == "" {
		c.MarkdownOut = "artifacts/verification.md"
	}
}

// Report mirrors the machine-readable acceptance artifact.
type Report struct {
	GeneratedAt           string     `json:"generated_at"`
	Command               string     `json:"command"`
	Kills                 int        `json:"kills"`
	RecoveryMaxMS         float64    `json:"recovery_max_ms"`
	RecoveryP95MS         float64    `json:"recovery_p95_ms"`
	BaselineDrainPerSec   float64    `json:"baseline_drain_per_sec"`
	TakeoverDrainPerSec   float64    `json:"takeover_drain_per_sec"`
	DrainRatio            float64    `json:"drain_ratio"`
	BaselineWritePerSec   float64    `json:"baseline_write_per_sec"`
	TakeoverWritePerSec   float64    `json:"takeover_write_per_sec"`
	WriteRatio            float64    `json:"write_ratio"`
	DuplicateValidOutputs int        `json:"duplicate_valid_outputs"`
	OrphanOutputs         int        `json:"orphan_outputs"`
	CorruptOutputs        int        `json:"corrupt_outputs"`
	MissingOutputs        int        `json:"missing_outputs"`
	AckedWrites           uint64     `json:"acked_writes"`
	AckedLost             uint64     `json:"acked_lost"`
	LastAckedSeq          uint64     `json:"last_acked_seq"`
	RecoveredSeq          uint64     `json:"recovered_seq"`
	TasksCompleted        int        `json:"tasks_completed"`
	BaselineTasksDone     int        `json:"baseline_tasks_completed"`
	BacklogRemaining      int        `json:"backlog_remaining"`
	Elapsed               string     `json:"elapsed"`
	RecoveriesMS          []float64  `json:"recoveries_ms"`
	Passed                bool       `json:"passed"`
	Failures              []string   `json:"failures"`
	Config                ConfigView `json:"config"`
}

// ConfigView records the effective acceptance parameters.
type ConfigView struct {
	Root          string  `json:"root"`
	BinPath       string  `json:"bin_path"`
	Kills         int     `json:"kills"`
	BaselineTasks int     `json:"baseline_tasks"`
	ChaosTasks    int     `json:"chaos_tasks"`
	TaskCost      int64   `json:"task_cost"`
	KillHold      int64   `json:"kill_hold"`
	KillTasks     int     `json:"kill_tasks"`
	ReadyTimeout  int64   `json:"ready_timeout"`
	RecoveryLimit int64   `json:"recovery_limit"`
	WriteWorkers  int     `json:"write_workers"`
	WritePayload  int     `json:"write_payload_bytes"`
	DrainRatioMin float64 `json:"drain_ratio_minimum"`
	WriteRatioMin float64 `json:"write_ratio_minimum"`
	JSONOut       string  `json:"json_out"`
	MarkdownOut   string  `json:"markdown_out"`
}

func viewOf(c Config) ConfigView {
	return ConfigView{
		Root: c.Root, BinPath: c.BinPath, Kills: c.Kills,
		BaselineTasks: c.BaselineTasks, ChaosTasks: c.ChaosTasks,
		TaskCost: int64(c.TaskCost), KillHold: int64(c.KillHold),
		KillTasks:    c.KillTasks,
		ReadyTimeout: int64(c.ReadyTimeout), RecoveryLimit: int64(c.RecoveryLimit),
		WriteWorkers: c.WriteWorkers, WritePayload: c.WritePayload,
		DrainRatioMin: c.DrainRatioMin, WriteRatioMin: c.WriteRatioMin,
		JSONOut: c.JSONOut, MarkdownOut: c.MarkdownOut,
	}
}

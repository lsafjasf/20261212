package takeover

import (
	"errors"
	"time"
)

var (
	// ErrWorkerActive means another live worker still owns the directory.
	ErrWorkerActive = errors.New("takeover: another worker is active")
	// ErrStaleGeneration means a newer generation has fenced this worker.
	ErrStaleGeneration = errors.New("takeover: stale worker generation")
	// ErrFenced means a commit lost the generation-fence race.
	ErrFenced = errors.New("takeover: worker was fenced before publish")
	// ErrClosed means the engine is no longer accepting work.
	ErrClosed = errors.New("takeover: engine closed")
)

// Config identifies one worker generation. TaskCost models compaction work;
// tests and verification use it to make kill windows observable.
type Config struct {
	Dir        string
	Generation uint64
	WorkerID   string
	TaskCost   time.Duration
	Heartbeat  time.Duration
	Lease      time.Duration
}

func (c *Config) defaults() {
	if c.WorkerID == "" {
		c.WorkerID = "worker-unknown"
	}
	if c.Heartbeat <= 0 {
		c.Heartbeat = 500 * time.Millisecond
	}
	if c.Lease <= 0 {
		c.Lease = 15 * time.Second
	}
}

// Control is the atomically replaced worker status file.
type Control struct {
	Generation uint64 `json:"generation"`
	WorkerID   string `json:"worker_id"`
	WorkerPID  int    `json:"worker_pid"`
	State      string `json:"state"`
	StartedAt  string `json:"started_at"`
	ReadyAt    string `json:"ready_at"`
	Heartbeat  string `json:"heartbeat"`
	LeaseUntil string `json:"lease_until"`
}

// Output is one published immutable SST.
type Output struct {
	TaskID     string `json:"task_id"`
	OutputID   string `json:"output_id"`
	Path       string `json:"path"`
	Bytes      int    `json:"bytes"`
	SHA256     string `json:"sha256"`
	Generation uint64 `json:"generation"`
	WorkerID   string `json:"worker_id"`
	Committed  string `json:"committed"`
}

// Commit is one line of commits.log.
type Commit struct {
	Seq    uint64 `json:"seq"`
	Output Output `json:"output"`
}

// RunResult summarizes a worker's final drain.
type RunResult struct {
	Generation uint64
	Tasks      int
	Committed  int
	Reused     int
	Started    time.Time
	Finished   time.Time
}

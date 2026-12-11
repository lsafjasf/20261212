package takeover

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Engine owns one worker generation and its staging directory.
type Engine struct {
	cfg Config

	root        string
	outputDir   string
	stagingDir  string
	workersDir  string
	commitPath  string
	commitFile  *os.File
	fencePath   string
	fenceLock   string
	controlPath string

	hold      *os.File
	mu        sync.Mutex
	state     string
	started   time.Time
	readyAt   time.Time
	commitSeq uint64
	committed map[string]Commit
	progress  *os.File

	stopHeartbeat chan struct{}
	heartbeatDone chan struct{}
	heartbeatOn   bool
}

// Open acquires the exclusive worker slot for cfg.Generation and fences any
// older generation. A killed process releases the kernel lock immediately.
func Open(cfg Config) (*Engine, error) {
	if err := validateGeneration(cfg.Generation); err != nil {
		return nil, err
	}
	if cfg.Dir == "" {
		return nil, fmt.Errorf("takeover: empty data directory")
	}
	cfg.defaults()

	e := &Engine{
		cfg:           cfg,
		root:          cfg.Dir,
		outputDir:     filepath.Join(cfg.Dir, "outputs"),
		stagingDir:    filepath.Join(cfg.Dir, "staging", fmt.Sprintf("gen-%04d", cfg.Generation)),
		workersDir:    filepath.Join(cfg.Dir, "workers"),
		commitPath:    filepath.Join(cfg.Dir, "commits.log"),
		fencePath:     filepath.Join(cfg.Dir, "fence.json"),
		fenceLock:     filepath.Join(cfg.Dir, "fence.lock"),
		controlPath:   filepath.Join(cfg.Dir, "control.json"),
		state:         "starting",
		started:       time.Now().UTC(),
		committed:     make(map[string]Commit),
		stopHeartbeat: make(chan struct{}),
		heartbeatDone: make(chan struct{}),
	}
	for _, dir := range []string{e.root, e.outputDir, e.workersDir,
		filepath.Join(e.root, "staging")} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
	}

	hold, err := acquireProcessLock(filepath.Join(e.root, "worker.lock"))
	if err != nil {
		return nil, err
	}
	e.hold = hold
	if err := e.activateFence(); err != nil {
		e.Close()
		return nil, err
	}
	_, byTask, maxSeq, err := loadCommits(e.commitPath)
	if err != nil {
		e.Close()
		return nil, err
	}
	e.committed = byTask
	e.commitSeq = maxSeq
	e.commitFile, err = os.OpenFile(e.commitPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		e.Close()
		return nil, err
	}

	if err := e.cleanStaging(); err != nil {
		e.Close()
		return nil, err
	}
	if err := os.MkdirAll(e.stagingDir, 0o700); err != nil {
		e.Close()
		return nil, err
	}
	progressPath := filepath.Join(e.workersDir, cfg.WorkerID+".progress")
	e.progress, err = os.OpenFile(progressPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		e.Close()
		return nil, err
	}
	logPath := filepath.Join(e.workersDir, cfg.WorkerID+".log")
	if f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600); err == nil {
		_ = f.Close()
	}

	e.mu.Lock()
	e.state = "running"
	e.readyAt = time.Now().UTC()
	err = e.writeControlLocked()
	e.mu.Unlock()
	if err != nil {
		e.Close()
		return nil, err
	}
	e.heartbeatOn = true
	go e.heartbeatLoop()
	return e, nil
}

func (e *Engine) activateFence() error {
	st := fenceState{
		Generation: e.cfg.Generation,
		WorkerID:   e.cfg.WorkerID,
		PID:        os.Getpid(),
		StartedNS:  e.started.UnixNano(),
	}
	return withFileLock(e.fenceLock, func() error {
		cur, err := readFence(e.fencePath)
		if err != nil {
			return err
		}
		if cur.Generation > e.cfg.Generation {
			return ErrStaleGeneration
		}
		return writeFence(e.fencePath, st)
	})
}

func (e *Engine) cleanStaging() error {
	stagingRoot := filepath.Join(e.root, "staging")
	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		return err
	}
	for _, ent := range entries {
		if err := os.RemoveAll(filepath.Join(stagingRoot, ent.Name())); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) currentGenerationLocked() bool {
	cur, err := readFence(e.fencePath)
	return err == nil && cur.Generation == e.cfg.Generation &&
		cur.WorkerID == e.cfg.WorkerID
}

func (e *Engine) writeControlLocked() error {
	now := time.Now().UTC()
	ctrl := Control{
		Generation: e.cfg.Generation,
		WorkerID:   e.cfg.WorkerID,
		WorkerPID:  os.Getpid(),
		State:      e.state,
		StartedAt:  e.started.Format(time.RFC3339Nano),
		Heartbeat:  now.Format(time.RFC3339Nano),
		LeaseUntil: now.Add(e.cfg.Lease).Format(time.RFC3339Nano),
	}
	if !e.readyAt.IsZero() {
		ctrl.ReadyAt = e.readyAt.Format(time.RFC3339Nano)
	}
	return atomicWrite(e.controlPath, mustJSON(ctrl))
}

func (e *Engine) heartbeatLoop() {
	defer close(e.heartbeatDone)
	ticker := time.NewTicker(e.cfg.Heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			e.mu.Lock()
			if e.state == "running" {
				_ = e.writeControlLocked()
			}
			e.mu.Unlock()
		case <-e.stopHeartbeat:
			return
		}
	}
}

func (e *Engine) setState(state string) error {
	e.mu.Lock()
	e.state = state
	err := e.writeControlLocked()
	e.mu.Unlock()
	return err
}

// Close releases resources. It is not required after SIGKILL; the kernel
// releases the worker and fence locks.
func (e *Engine) Close() error {
	var first error
	if e.stopHeartbeat != nil && e.heartbeatOn {
		select {
		case <-e.stopHeartbeat:
		default:
			close(e.stopHeartbeat)
			<-e.heartbeatDone
		}
		e.heartbeatOn = false
	}
	e.mu.Lock()
	if e.progress != nil {
		if err := e.progress.Close(); err != nil && first == nil {
			first = err
		}
		e.progress = nil
	}
	if e.commitFile != nil {
		if err := e.commitFile.Close(); err != nil && first == nil {
			first = err
		}
		e.commitFile = nil
	}
	e.mu.Unlock()
	if err := releaseProcessLock(e.hold); err != nil && first == nil {
		first = err
	}
	e.hold = nil
	return first
}

// Committed returns a snapshot of task IDs already durable in commits.log.
func (e *Engine) Committed() map[string]Commit {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make(map[string]Commit, len(e.committed))
	for k, v := range e.committed {
		out[k] = v
	}
	return out
}

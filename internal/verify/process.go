package verify

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"

	"lsmtakeover/internal/takeover"
)

type workerProc struct {
	cmd     *exec.Cmd
	waitCh  chan error
	reaped  bool
	waitErr error
	logFile *os.File
}

func workerName(gen uint64) string {
	return fmt.Sprintf("worker-%04d", gen)
}

func startWorker(cfg Config, dir string, gen uint64, tasksFile string) (*workerProc, error) {
	name := workerName(gen)
	logPath := filepath.Join(dir, "workers", name+".command.log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(cfg.BinPath,
		"-dir", dir,
		"-generation", strconv.FormatUint(gen, 10),
		"-worker-id", name,
		"-tasks-file", tasksFile,
		"-task-cost", cfg.TaskCost.String(),
		"-heartbeat", "500ms",
	)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		logFile.Close()
		return nil, err
	}
	p := &workerProc{cmd: cmd, waitCh: make(chan error, 1), logFile: logFile}
	go func() { p.waitCh <- cmd.Wait() }()
	return p, nil
}

func (p *workerProc) pollExit() (bool, error) {
	if p.reaped {
		return true, p.waitErr
	}
	select {
	case err := <-p.waitCh:
		p.reaped = true
		p.waitErr = err
		return true, err
	default:
		return false, nil
	}
}

func (p *workerProc) waitExit() (time.Time, error) {
	if !p.reaped {
		p.waitErr = <-p.waitCh
		p.reaped = true
	}
	p.logFile.Close()
	return time.Now(), p.waitErr
}

func (p *workerProc) kill() (time.Time, error) {
	if !p.reaped {
		_ = p.cmd.Process.Kill()
		p.waitErr = <-p.waitCh
		p.reaped = true
	}
	p.logFile.Close()
	return time.Now(), p.waitErr
}

func waitReady(cfg Config, p *workerProc, dir string, gen uint64) (time.Time, error) {
	deadline := time.Now().Add(cfg.ReadyTimeout)
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()
	for {
		control, err := readControl(filepath.Join(dir, "control.json"))
		if err == nil && control.Generation == gen &&
			control.WorkerID == workerName(gen) &&
			control.State == "running" && control.ReadyAt != "" {
			return time.Now(), nil
		}
		if exited, waitErr := p.pollExit(); exited {
			if waitErr == nil {
				waitErr = errors.New("worker exited before becoming ready")
			}
			return time.Time{}, waitErr
		}
		if time.Now().After(deadline) {
			return time.Time{}, fmt.Errorf("worker generation %d not ready within %s", gen, cfg.ReadyTimeout)
		}
		<-ticker.C
	}
}

func waitProgress(cfg Config, p *workerProc, dir string, gen uint64, tasks int) error {
	if tasks <= 0 {
		return nil
	}
	path := filepath.Join(dir, "workers", workerName(gen)+".progress")
	deadline := time.Now().Add(cfg.ReadyTimeout)
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()
	for {
		if data, err := os.ReadFile(path); err == nil &&
			bytes.Count(data, []byte{'\n'}) >= tasks {
			return nil
		}
		if exited, waitErr := p.pollExit(); exited {
			if waitErr == nil {
				waitErr = errors.New("worker drained before kill target")
			}
			return waitErr
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("worker generation %d did not complete %d tasks", gen, tasks)
		}
		<-ticker.C
	}
}

func readControl(path string) (takeover.Control, error) {
	var c takeover.Control
	data, err := os.ReadFile(path)
	if err != nil {
		return c, err
	}
	err = json.Unmarshal(data, &c)
	return c, err
}

package takeover

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

func mustJSON(v any) []byte {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return data
}

// Run drains the supplied task IDs. Committed tasks are skipped, so restarting
// the same generation is idempotent.
func (e *Engine) Run(ctx context.Context, tasks []string) (RunResult, error) {
	res := RunResult{Generation: e.cfg.Generation, Tasks: len(tasks), Started: e.started}
	for _, task := range tasks {
		if err := ctx.Err(); err != nil {
			_ = e.setState("stopped")
			res.Finished = time.Now().UTC()
			return res, err
		}
		if prev, ok := e.lookupCommit(task); ok {
			if err := e.repairOutput(task); err != nil {
				return res, err
			}
			_ = prev
			res.Reused++
			continue
		}
		if e.cfg.TaskCost > 0 {
			timer := time.NewTimer(e.cfg.TaskCost)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				_ = e.setState("stopped")
				res.Finished = time.Now().UTC()
				return res, ctx.Err()
			}
		}

		data, digest, err := TaskTable(task)
		if err != nil {
			return res, err
		}
		temp, err := e.writeStaging(task, data)
		if err != nil {
			return res, err
		}
		c, err := e.publish(task, temp, data, digest)
		if err != nil {
			if errors.Is(err, ErrFenced) {
				_ = e.setState("fenced")
			}
			return res, err
		}
		e.progressLine(c.Seq, task, "committed")
		res.Committed++
	}

	_ = e.commitFile.Sync()
	_ = syncDir(e.outputDir)
	_ = os.RemoveAll(e.stagingDir)
	_ = e.setState("drained")
	res.Finished = time.Now().UTC()
	return res, nil
}

func (e *Engine) lookupCommit(task string) (Commit, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	c, ok := e.committed[task]
	return c, ok
}

func (e *Engine) writeStaging(task string, data []byte) (string, error) {
	path := filepath.Join(e.stagingDir, task+".part")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return "", err
	}
	_, err = f.Write(data)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(path)
		return "", err
	}
	return path, nil
}

func (e *Engine) publish(task, temp string, data []byte, digest string) (Commit, error) {
	var c Commit
	name := OutputName(task, digest)
	err := withFileLock(e.fenceLock, func() error {
		if !e.currentGenerationLocked() {
			return ErrFenced
		}
		final := filepath.Join(e.outputDir, name)
		if err := os.Rename(temp, final); err != nil {
			return err
		}
		e.mu.Lock()
		defer e.mu.Unlock()
		seq := e.commitSeq + 1
		c = Commit{
			Seq: seq,
			Output: Output{
				TaskID:     task,
				OutputID:   digest,
				Path:       name,
				Bytes:      len(data),
				SHA256:     digest,
				Generation: e.cfg.Generation,
				WorkerID:   e.cfg.WorkerID,
				Committed:  time.Now().UTC().Format(time.RFC3339Nano),
			},
		}
		if err := appendCommit(e.commitFile, c); err != nil {
			return err
		}
		e.commitSeq = seq
		e.committed[task] = c
		return nil
	})
	return c, err
}

// repairOutput handles the tiny window where a previous process renamed the
// deterministic final file but died before appending its commit record. The
// bytes and final path are identical, so repairing cannot create a duplicate.
func (e *Engine) repairOutput(task string) error {
	c, ok := e.lookupCommit(task)
	if !ok {
		return nil
	}
	path := filepath.Join(e.outputDir, c.Output.Path)
	if data, err := os.ReadFile(path); err == nil {
		gotTask, decodeErr := DecodeTaskTable(data)
		if decodeErr == nil && gotTask == task {
			return nil
		}
	}
	data, digest, err := TaskTable(task)
	if err != nil {
		return err
	}
	temp, err := e.writeStaging(task, data)
	if err != nil {
		return err
	}
	name := OutputName(task, digest)
	return withFileLock(e.fenceLock, func() error {
		if !e.currentGenerationLocked() {
			return ErrFenced
		}
		if err := os.Rename(temp, filepath.Join(e.outputDir, name)); err != nil {
			return err
		}
		return nil
	})
}

func (e *Engine) progressLine(seq uint64, task, phase string) {
	if e.progress == nil {
		return
	}
	_, _ = fmt.Fprintf(e.progress, "%d\t%s\t%s\t%s\n",
		seq, task, phase, time.Now().UTC().Format(time.RFC3339Nano))
}

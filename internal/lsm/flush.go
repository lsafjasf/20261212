package lsm

import "os"

func (e *Engine) flushLoop() {
	defer e.flushWG.Done()
	for {
		select {
		case <-e.flushStop:
			return
		case <-e.flushWake:
		}
		e.drainFlushes()
	}
}

// drainFlushes processes the frozen FIFO from its head. Jobs are removed by
// runFlushJob only after their SST is installed; a failed head stays queued
// and stops the drain so the worker does not spin on a persistent error.
func (e *Engine) drainFlushes() {
	for {
		e.mu.Lock()
		if len(e.frozen) == 0 {
			e.mu.Unlock()
			return
		}
		job := e.frozen[0]
		e.mu.Unlock()

		e.runFlushJob(job)
		job.signal()
		if job.err != nil {
			e.mu.RLock()
			stillHead := len(e.frozen) > 0 && e.frozen[0] == job
			e.mu.RUnlock()
			if stillHead {
				return
			}
		}
	}
}

// runFlushJob writes the frozen generation to L0 SSTs, installs them under
// the commit lock, removes the queued generation and deletes its WAL segment
// now that the records are durably inside the SST.
func (e *Engine) runFlushJob(job *flushJob) {
	tables, err := e.writeMemToSSTs(job.mem, 0)
	if err != nil {
		job.err = err
		e.mu.Lock()
		e.bgErrors++
		e.lastBGError = "flush: " + err.Error()
		e.mu.Unlock()
		e.logf("flush failed for generation %d: %v", job.id, err)
		return
	}

	e.mu.Lock()
	e.levels[0] = append(e.levels[0], tables...)
	for i, queued := range e.frozen {
		if queued == job {
			e.frozen = append(e.frozen[:i], e.frozen[i+1:]...)
			break
		}
	}
	e.flushes++
	e.mu.Unlock()

	if job.wal != nil {
		_ = job.wal.syncClose()
	}
	_ = os.Remove(job.walPath)
}

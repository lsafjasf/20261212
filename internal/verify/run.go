package verify

import (
	"fmt"
	"os"
	"path/filepath"
	"time"
)

type phaseMetrics struct {
	DrainPerSec float64
	WritePerSec float64
	Completed   int
	Backlog     int
	Duplicates  int
	Orphans     int
	Corrupt     int
	Missing     int
}

// Run performs baseline and chaos phases with real subprocess workers.
func Run(cfg Config) (Report, error) {
	cfg.Defaults()
	started := time.Now()
	rep := reportShell(cfg)
	var fatal error

	if err := os.RemoveAll(cfg.Root); err != nil {
		return rep, err
	}
	if err := os.MkdirAll(cfg.Root, 0o700); err != nil {
		return rep, err
	}
	acks, err := startAckBench(filepath.Join(cfg.Root, "wal"), cfg.WriteWorkers, cfg.WritePayload)
	if err != nil {
		return rep, err
	}

	baseTasks := makeTasks("base-task", cfg.BaselineTasks)
	base, err := runBaseline(cfg, acks, baseTasks)
	if err != nil {
		fatal = fmt.Errorf("baseline: %w", err)
	}
	var chaos phaseMetrics
	var recoveries []float64
	if fatal == nil {
		chaos, recoveries, err = runChaos(cfg, acks)
		if err != nil {
			fatal = fmt.Errorf("chaos: %w", err)
		}
	}

	acked, lastAcked, recovered, ackErr := acks.stop(filepath.Join(cfg.Root, "wal"))
	if fatal == nil && ackErr != nil {
		fatal = fmt.Errorf("ack WAL: %w", ackErr)
	}

	rep.Elapsed = time.Since(started).Round(time.Millisecond).String()
	rep.BaselineDrainPerSec = rounded(base.DrainPerSec)
	rep.TakeoverDrainPerSec = rounded(chaos.DrainPerSec)
	rep.BaselineWritePerSec = rounded(base.WritePerSec)
	rep.TakeoverWritePerSec = rounded(chaos.WritePerSec)
	rep.BaselineTasksDone = base.Completed
	rep.TasksCompleted = chaos.Completed
	rep.BacklogRemaining = chaos.Backlog
	rep.DuplicateValidOutputs = chaos.Duplicates
	rep.OrphanOutputs = chaos.Orphans
	rep.CorruptOutputs = chaos.Corrupt
	rep.MissingOutputs = chaos.Missing
	rep.RecoveriesMS = recoveries
	rep.Kills = len(recoveries)
	rep.AckedWrites = acked
	rep.LastAckedSeq = lastAcked
	rep.RecoveredSeq = recovered
	if lastAcked > recovered {
		rep.AckedLost = lastAcked - recovered
	}
	if base.DrainPerSec > 0 {
		rep.DrainRatio = rounded(chaos.DrainPerSec / base.DrainPerSec)
	}
	if base.WritePerSec > 0 {
		rep.WriteRatio = rounded(chaos.WritePerSec / base.WritePerSec)
	}
	rep.RecoveryMaxMS, rep.RecoveryP95MS = recoveryStats(recoveries)

	if fatal != nil {
		rep.Failures = append(rep.Failures, fatal.Error())
	}
	evaluate(&rep, cfg, chaos)
	rep.Passed = len(rep.Failures) == 0
	return rep, fatal
}

func runBaseline(cfg Config, acks *ackBench, tasks []string) (phaseMetrics, error) {
	var out phaseMetrics
	dir := filepath.Join(cfg.Root, "baseline")
	if err := prepareRunDir(dir); err != nil {
		return out, err
	}
	tasksFile := filepath.Join(dir, "tasks.txt")
	if err := writeTaskFile(tasksFile, tasks); err != nil {
		return out, err
	}
	p, err := startWorker(cfg, dir, 1, tasksFile)
	if err != nil {
		return out, err
	}
	ready, err := waitReady(cfg, p, dir, 1)
	if err != nil {
		p.kill()
		return out, err
	}
	writeStart := acks.mark()
	exitAt, err := p.waitExit()
	if err != nil {
		return out, fmt.Errorf("worker exited with error: %w", err)
	}
	writeEnd := acks.mark()
	elapsed := exitAt.Sub(ready).Seconds()
	if elapsed <= 0 {
		return out, fmt.Errorf("invalid baseline duration")
	}
	out.DrainPerSec = float64(len(tasks)) / elapsed
	out.WritePerSec = rate(writeStart, writeEnd)

	ins, err := inspectRun(dir, tasks)
	if err != nil {
		return out, err
	}
	out.Completed, out.Backlog = ins.Completed, ins.Backlog
	out.Duplicates, out.Orphans = ins.Duplicates, ins.Orphans
	out.Corrupt, out.Missing = ins.Corrupt, ins.Missing
	if ins.Completed != len(tasks) || ins.Missing != 0 || ins.Corrupt != 0 {
		return out, fmt.Errorf("baseline did not complete cleanly: %+v", ins)
	}
	return out, nil
}

func runChaos(cfg Config, acks *ackBench) (phaseMetrics, []float64, error) {
	var out phaseMetrics
	dir := filepath.Join(cfg.Root, "chaos")
	tasks := makeTasks("chaos-task", cfg.ChaosTasks)
	if err := prepareRunDir(dir); err != nil {
		return out, nil, err
	}
	tasksFile := filepath.Join(dir, "tasks.txt")
	if err := writeTaskFile(tasksFile, tasks); err != nil {
		return out, nil, err
	}
	p, err := startWorker(cfg, dir, 1, tasksFile)
	if err != nil {
		return out, nil, err
	}
	ready, err := waitReady(cfg, p, dir, 1)
	if err != nil {
		p.kill()
		return out, nil, err
	}
	writeStart := acks.mark()
	recoveries := make([]float64, 0, cfg.Kills)

	for gen := 1; gen <= cfg.Kills; gen++ {
		if exited, err := p.pollExit(); exited {
			if err == nil {
				err = fmt.Errorf("worker generation %d drained before forced kill", gen)
			}
			return out, recoveries, err
		}
		if cfg.KillHold > 0 {
			time.Sleep(cfg.KillHold)
		}
		if err := waitProgress(cfg, p, dir, uint64(gen), cfg.KillTasks); err != nil {
			return out, recoveries, err
		}
		if exited, err := p.pollExit(); exited {
			if err == nil {
				err = fmt.Errorf("worker generation %d drained before forced kill", gen)
			}
			return out, recoveries, err
		}
		killAt, _ := p.kill()
		nextGen := uint64(gen + 1)
		p, err = startWorker(cfg, dir, nextGen, tasksFile)
		if err != nil {
			return out, recoveries, err
		}
		nextReady, err := waitReady(cfg, p, dir, nextGen)
		if err != nil {
			p.kill()
			return out, recoveries, err
		}
		recoveries = append(recoveries, rounded(float64(nextReady.Sub(killAt))/float64(time.Millisecond)))
	}

	exitAt, err := p.waitExit()
	if err != nil {
		return out, recoveries, fmt.Errorf("final worker exited with error: %w", err)
	}
	writeEnd := acks.mark()
	elapsed := exitAt.Sub(ready).Seconds()
	if elapsed <= 0 {
		return out, recoveries, fmt.Errorf("invalid takeover duration")
	}
	out.DrainPerSec = float64(len(tasks)) / elapsed
	out.WritePerSec = rate(writeStart, writeEnd)

	ins, err := inspectRun(dir, tasks)
	if err != nil {
		return out, recoveries, err
	}
	out.Completed, out.Backlog = ins.Completed, ins.Backlog
	out.Duplicates, out.Orphans = ins.Duplicates, ins.Orphans
	out.Corrupt, out.Missing = ins.Corrupt, ins.Missing
	// Staging leftovers are durable orphans even though they are not valid SSTs.
	out.Orphans += ins.StagingLeftovers
	control, controlErr := readControl(filepath.Join(dir, "control.json"))
	if controlErr == nil {
		if control.Generation != uint64(cfg.Kills+1) || control.State != "drained" {
			out.Corrupt++
		}
	}
	return out, recoveries, nil
}

func rate(start, end ackPoint) float64 {
	seconds := end.At.Sub(start.At).Seconds()
	if seconds <= 0 || end.Acked < start.Acked {
		return 0
	}
	return float64(end.Acked-start.Acked) / seconds
}

func reportShell(cfg Config) Report {
	return Report{
		GeneratedAt:  time.Now().UTC().Format(time.RFC3339Nano),
		Command:      "make verify",
		Failures:     []string{},
		RecoveriesMS: []float64{},
		Config:       viewOf(cfg),
	}
}

func rounded(v float64) float64 {
	return float64(int64(v*1000+0.5)) / 1000
}

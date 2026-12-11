package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"lsmtakeover/internal/verify"
)

func main() {
	var cfg verify.Config
	flag.StringVar(&cfg.Root, "root", "artifacts/run", "run directory")
	flag.StringVar(&cfg.BinPath, "bin", "bin/lsm-takeover", "worker binary")
	flag.IntVar(&cfg.Kills, "kills", 100, "consecutive SIGKILL count")
	flag.IntVar(&cfg.BaselineTasks, "baseline-tasks", 600, "normal-mode tasks")
	flag.IntVar(&cfg.ChaosTasks, "chaos-tasks", 3000, "takeover backlog tasks")
	flag.DurationVar(&cfg.TaskCost, "task-cost", 5*time.Millisecond, "work per task")
	flag.DurationVar(&cfg.KillHold, "kill-hold", 0, "minimum time before each SIGKILL")
	flag.IntVar(&cfg.KillTasks, "kill-tasks", 24, "tasks each generation completes before SIGKILL")
	flag.DurationVar(&cfg.ReadyTimeout, "ready-timeout", 5*time.Second, "worker readiness timeout")
	flag.DurationVar(&cfg.RecoveryLimit, "recovery-limit", 20*time.Second, "maximum allowed recovery")
	flag.IntVar(&cfg.WriteWorkers, "write-workers", 6, "concurrent acknowledged writers")
	flag.IntVar(&cfg.WritePayload, "write-payload", 48, "ack payload bytes")
	flag.Float64Var(&cfg.DrainRatioMin, "drain-ratio-min", 0.80, "minimum drain ratio")
	flag.Float64Var(&cfg.WriteRatioMin, "write-ratio-min", 0.70, "minimum write ratio")
	flag.StringVar(&cfg.JSONOut, "json-out", "artifacts/verification.json", "JSON report")
	flag.StringVar(&cfg.MarkdownOut, "markdown-out", "artifacts/verification.md", "Markdown report")
	flag.Parse()
	cfg.Defaults()

	report, runErr := verify.Run(cfg)
	if err := verify.WriteArtifacts(report, cfg.JSONOut, cfg.MarkdownOut); err != nil {
		fmt.Fprintf(os.Stderr, "lsmverify: write report: %v\n", err)
		os.Exit(1)
	}
	if runErr != nil {
		fmt.Fprintf(os.Stderr, "lsmverify: %v\n", runErr)
		os.Exit(1)
	}
	if !report.Passed {
		fmt.Fprintf(os.Stderr, "lsmverify: acceptance failed: %v\n", report.Failures)
		os.Exit(1)
	}
	fmt.Printf("PASS kills=%d drain_ratio=%.3f write_ratio=%.3f recovery_max=%.3fms\n",
		report.Kills, report.DrainRatio, report.WriteRatio, report.RecoveryMaxMS)
}

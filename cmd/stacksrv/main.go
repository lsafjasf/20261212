package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"stackbudget/internal/budget"
	"stackbudget/internal/service"
)

func main() {
	defaults := service.DefaultConfig()
	var (
		listen      = flag.String("listen", defaults.Listen, "data-plane address: unix:///path or tcp://host:port")
		control     = flag.String("control", defaults.Control, "HTTP metrics/control address; empty disables it")
		budgetMB    = flag.Int64("budget-mb", 512, "hard thread-stack budget in MiB")
		compact     = flag.Float64("compact-share", defaults.Shares[budget.Compact], "compact stack share")
		standard    = flag.Float64("standard-share", defaults.Shares[budget.Standard], "standard stack share")
		deep        = flag.Float64("deep-share", defaults.Shares[budget.Deep], "deep stack share")
		adaptive    = flag.Bool("adaptive", defaults.Adaptive, "track request shape and rebalance")
		lowWait     = flag.Duration("low-wait", defaults.LowPriorityWait, "maximum low-priority deferral")
		highWait    = flag.Duration("high-wait", defaults.HighPriorityWait, "maximum normal/high-priority wait")
		rebalanceIn = flag.Duration("rebalance-interval", defaults.RebalanceEvery, "adaptive rebalance interval")
	)
	flag.Parse()

	if err := raiseFileLimit(); err != nil {
		log.Printf("raise file limit: %v", err)
	}
	shares := budget.Shares{*compact, *standard, *deep}
	if _, err := shares.Normalize(); err != nil {
		log.Fatal(err)
	}
	cfg := defaults
	cfg.Listen = *listen
	cfg.Control = *control
	cfg.BudgetBytes = *budgetMB << 20
	cfg.Shares = shares
	cfg.Adaptive = *adaptive
	cfg.LowPriorityWait = *lowWait
	cfg.HighPriorityWait = *highWait
	cfg.RebalanceEvery = *rebalanceIn

	srv, err := service.New(cfg)
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("data-plane=%s control=%s stack-budget=%dMiB shares=%.3f/%.3f/%.3f",
		cfg.Listen, cfg.Control, cfg.BudgetBytes>>20, shares[0], shares[1], shares[2])
	if err := srv.Run(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "server: %v\n", err)
		os.Exit(1)
	}
}

func raiseFileLimit() error {
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		return err
	}
	if limit.Cur >= limit.Max {
		return nil
	}
	limit.Cur = limit.Max
	return syscall.Setrlimit(syscall.RLIMIT_NOFILE, &limit)
}

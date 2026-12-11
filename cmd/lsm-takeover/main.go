package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"lsmtakeover/internal/takeover"
)

func main() {
	var (
		dir       = flag.String("dir", "", "data directory")
		gen       = flag.Uint64("generation", 1, "worker generation")
		workerID  = flag.String("worker-id", "", "worker id")
		tasksFile = flag.String("tasks-file", "", "newline-delimited compaction task ids")
		taskCost  = flag.Duration("task-cost", 2*time.Millisecond, "simulated compaction work per task")
		heartbeat = flag.Duration("heartbeat", 500*time.Millisecond, "control heartbeat interval")
	)
	flag.Parse()
	if *dir == "" || *tasksFile == "" {
		fmt.Fprintln(os.Stderr, "lsm-takeover: -dir and -tasks-file are required")
		os.Exit(2)
	}
	tasks, err := readTasks(*tasksFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "lsm-takeover: %v\n", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	engine, err := takeover.Open(takeover.Config{
		Dir:        *dir,
		Generation: *gen,
		WorkerID:   *workerID,
		TaskCost:   *taskCost,
		Heartbeat:  *heartbeat,
		Lease:      15 * time.Second,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "lsm-takeover: open generation %d: %v\n", *gen, err)
		os.Exit(1)
	}
	defer engine.Close()
	if _, err := engine.Run(ctx, tasks); err != nil {
		if ctx.Err() != nil {
			return
		}
		fmt.Fprintf(os.Stderr, "lsm-takeover: run generation %d: %v\n", *gen, err)
		os.Exit(1)
	}
}

func readTasks(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []string
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line != "" {
			out = append(out, line)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

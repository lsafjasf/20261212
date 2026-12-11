package main

import (
	"fmt"
	"sync/atomic"
	"time"

	"github.com/lsafjasf/20261212/clock"
)

func runDeadlineCheck() (uint64, time.Duration, time.Duration) {
	scheduler, err := clock.New(clock.DefaultConfig())
	if err != nil {
		panic(err)
	}
	defer scheduler.Close()

	const batchCount = 5_000
	const interactiveCount = 500
	const total = batchCount + interactiveCount
	var arrived atomic.Int64
	var maxInteractive atomic.Int64
	var maxBatch atomic.Int64
	done := make(chan struct{})

	now := time.Now()
	requests := make([]clock.Request, 0, total)
	for i := 0; i < batchCount; i++ {
		requests = append(requests, clock.Request{
			Deadline: now.Add(time.Duration(5+i%250) * time.Millisecond),
			Priority: clock.PriorityBatch,
			Callback: func(event clock.Event) {
				storeMax(&maxBatch, event.Lateness)
				if arrived.Add(1) == total {
					close(done)
				}
			},
		})
	}
	for i := 0; i < interactiveCount; i++ {
		requests = append(requests, clock.Request{
			Deadline: now.Add(time.Duration(10+i%240) * time.Millisecond),
			Priority: clock.PriorityInteractive,
			Callback: func(event clock.Event) {
				storeMax(&maxInteractive, event.Lateness)
				if arrived.Add(1) == total {
					close(done)
				}
			},
		})
	}
	if _, err := scheduler.ScheduleMany(requests); err != nil {
		panic(err)
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		fmt.Println("deadline check timed out")
		return 1, time.Hour, time.Hour
	}
	stats := scheduler.Stats()
	return stats.InteractiveMissed,
		time.Duration(maxInteractive.Load()),
		time.Duration(maxBatch.Load())
}

func storeMax(target *atomic.Int64, value time.Duration) {
	for {
		current := target.Load()
		if int64(value) <= current {
			return
		}
		if target.CompareAndSwap(current, int64(value)) {
			return
		}
	}
}

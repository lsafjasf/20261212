// Package resource measures the wall time, CPU time and resident memory of a
// single run. Memory is sampled from /proc/self/statm so the measurement
// itself stays allocation-light and works under GOMAXPROCS constraints.
package resource

import (
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

// Snapshot is the resource usage of one completed run.
type Snapshot struct {
	WallSeconds       float64 `json:"wall_seconds"`
	CPUSeconds        float64 `json:"cpu_seconds"`
	CPUCores          float64 `json:"cpu_cores"`
	BaselineRSSBytes  int64   `json:"baseline_rss_bytes"`
	PeakRSSBytes      int64   `json:"peak_rss_bytes"`
	ExtraMemoryBytes  int64   `json:"extra_memory_bytes"`
	MessagesPerSecond float64 `json:"messages_per_second"`
}

// Monitor samples CPU time and RSS across the lifetime of a run.
type Monitor struct {
	start    time.Time
	startCPU float64
	baseline int64
	peak     atomic.Int64
	stop     chan struct{}
	done     chan struct{}
}

func rssBytes() int64 {
	data, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0
	}
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0
	}
	pages, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil {
		return 0
	}
	return pages * int64(os.Getpagesize())
}

func cpuSeconds() float64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	return timevalSeconds(ru.Utime) + timevalSeconds(ru.Stime)
}

func timevalSeconds(tv syscall.Timeval) float64 {
	return float64(tv.Sec) + float64(tv.Usec)/1_000_000.0
}

// Start captures the baseline memory and start timestamps, then samples peak
// RSS in the background until Stop is called.
func Start() *Monitor {
	m := &Monitor{
		start:    time.Now(),
		startCPU: cpuSeconds(),
		baseline: rssBytes(),
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}
	m.peak.Store(m.baseline)
	go m.sampleLoop()
	return m
}

func (m *Monitor) sampleLoop() {
	defer close(m.done)
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-m.stop:
			m.observe(rssBytes())
			return
		case <-ticker.C:
			m.observe(rssBytes())
		}
	}
}

func (m *Monitor) observe(rss int64) {
	for {
		cur := m.peak.Load()
		if rss <= cur || m.peak.CompareAndSwap(cur, rss) {
			return
		}
	}
}

// Stop ends sampling and returns the final snapshot for messageCount.
func (m *Monitor) Stop(messageCount int64) Snapshot {
	close(m.stop)
	<-m.done
	wall := time.Since(m.start).Seconds()
	cpu := cpuSeconds() - m.startCPU
	peak := m.peak.Load()
	cores := 0.0
	if wall > 0 {
		cores = cpu / wall
	}
	mps := 0.0
	if wall > 0 {
		mps = float64(messageCount) / wall
	}
	return Snapshot{
		WallSeconds:       wall,
		CPUSeconds:        cpu,
		CPUCores:          cores,
		BaselineRSSBytes:  m.baseline,
		PeakRSSBytes:      peak,
		ExtraMemoryBytes:  peak - m.baseline,
		MessagesPerSecond: mps,
	}
}

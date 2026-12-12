package service

import (
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

type MemorySnapshot struct {
	StackInuseBytes     uint64 `json:"stack_inuse_bytes"`
	StackSysBytes       uint64 `json:"stack_sys_bytes"`
	HeapAllocBytes      uint64 `json:"heap_alloc_bytes"`
	RSSBytes            uint64 `json:"rss_bytes"`
	PeakStackInuseBytes uint64 `json:"peak_stack_inuse_bytes"`
	PeakRSSBytes        uint64 `json:"peak_rss_bytes"`
	Goroutines          int    `json:"goroutines"`
}

type memoryTracker struct {
	stackInuse atomic.Uint64
	stackSys   atomic.Uint64
	heapAlloc  atomic.Uint64
	rss        atomic.Uint64
	peakStack  atomic.Uint64
	peakRSS    atomic.Uint64
}

func (m *memoryTracker) run(stop <-chan struct{}) {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	var stats runtime.MemStats
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			runtime.ReadMemStats(&stats)
			m.stackInuse.Store(stats.StackInuse)
			m.stackSys.Store(stats.StackSys)
			m.heapAlloc.Store(stats.HeapAlloc)
			m.updatePeak(&m.peakStack, stats.StackInuse)
			if rss, err := processRSS(); err == nil {
				m.rss.Store(rss)
				m.updatePeak(&m.peakRSS, rss)
			}
		}
	}
}

func (m *memoryTracker) updatePeak(target *atomic.Uint64, value uint64) {
	for {
		old := target.Load()
		if value <= old || target.CompareAndSwap(old, value) {
			return
		}
	}
}

func (m *memoryTracker) snapshot() MemorySnapshot {
	return MemorySnapshot{
		StackInuseBytes:     m.stackInuse.Load(),
		StackSysBytes:       m.stackSys.Load(),
		HeapAllocBytes:      m.heapAlloc.Load(),
		RSSBytes:            m.rss.Load(),
		PeakStackInuseBytes: m.peakStack.Load(),
		PeakRSSBytes:        m.peakRSS.Load(),
		Goroutines:          runtime.NumGoroutine(),
	}
}

func processRSS() (uint64, error) {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, err
	}
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.HasPrefix(line, "VmRSS:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			break
		}
		kib, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return 0, err
		}
		return kib << 10, nil
	}
	return 0, os.ErrNotExist
}

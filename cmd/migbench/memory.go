package main

import (
	"os"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// MemoryBlock captures the same memory evidence as the acceptance artifact.
type MemoryBlock struct {
	VmHWMMB          float64 `json:"vm_hwm_mb"`
	VmRSSMB          float64 `json:"vm_rss_mb"`
	SampledPeakRSSMB float64 `json:"sampled_peak_rss_mb"`
	HeapAllocMB      float64 `json:"heap_alloc_mb"`
	SysMB            float64 `json:"sys_mb"`
	LimitMB          int     `json:"limit_mb"`
}

type memorySampler struct {
	stop    chan struct{}
	done    chan struct{}
	peakRSS float64
	pageKB  float64
}

func startMemorySampler(interval time.Duration) *memorySampler {
	s := &memorySampler{
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
		pageKB: float64(os.Getpagesize()) / 1024,
	}
	go s.loop(interval)
	return s
}

func (s *memorySampler) loop(interval time.Duration) {
	defer close(s.done)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
			if rss := currentRSSMB(s.pageKB); rss > s.peakRSS {
				s.peakRSS = rss
			}
		}
	}
}

func (s *memorySampler) Stop() MemoryBlock {
	close(s.stop)
	<-s.done
	if rss := currentRSSMB(s.pageKB); rss > s.peakRSS {
		s.peakRSS = rss
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return MemoryBlock{
		VmHWMMB:          vmHWMMB(),
		VmRSSMB:          rssOrZero(s.pageKB),
		SampledPeakRSSMB: s.peakRSS,
		HeapAllocMB:      float64(ms.HeapAlloc) / (1024 * 1024),
		SysMB:            float64(ms.Sys) / (1024 * 1024),
	}
}

func currentRSSMB(pageKB float64) float64 {
	data, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0
	}
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0
	}
	pages, err := strconv.ParseFloat(fields[1], 64)
	if err != nil {
		return 0
	}
	return pages * pageKB / 1024
}

func rssOrZero(pageKB float64) float64 {
	return currentRSSMB(pageKB)
}

func vmHWMMB() float64 {
	var rusage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &rusage); err == nil && rusage.Maxrss > 0 {
		return float64(rusage.Maxrss) / 1024
	}
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmHWM:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				if kb, err := strconv.ParseFloat(fields[1], 64); err == nil {
					return kb / 1024
				}
			}
		}
	}
	return 0
}

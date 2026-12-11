package main

import (
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type memorySampler struct {
	stop chan struct{}
	done chan struct{}
	peak atomic.Uint64
}

func processRSSBytes() uint64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		return stats.Sys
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
		if err == nil {
			return kib << 10
		}
		break
	}
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return stats.Sys
}

func startMemorySampler() *memorySampler {
	sampler := &memorySampler{
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}
	sampler.peak.Store(processRSSBytes())
	var once sync.Once
	go func() {
		defer once.Do(func() { close(sampler.done) })
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-sampler.stop:
				return
			case <-ticker.C:
				current := processRSSBytes()
				for {
					peak := sampler.peak.Load()
					if current <= peak || sampler.peak.CompareAndSwap(peak, current) {
						break
					}
				}
			}
		}
	}()
	return sampler
}

func (s *memorySampler) finish() uint64 {
	close(s.stop)
	<-s.done
	return s.peak.Load()
}

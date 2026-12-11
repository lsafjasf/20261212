package harness

import (
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// RSSBytes returns resident set size on Linux, or zero when unavailable.
func RSSBytes() int64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.HasPrefix(line, "VmRSS:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0
		}
		kb, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			return 0
		}
		return kb * 1024
	}
	return 0
}

type rssSampler struct {
	stop chan struct{}
	done chan struct{}
	peak atomic.Int64
}

func startRSSSampler() *rssSampler {
	sampler := &rssSampler{
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}
	sampler.peak.Store(RSSBytes())
	go func() {
		defer close(sampler.done)
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				sampler.observe(RSSBytes())
			case <-sampler.stop:
				sampler.observe(RSSBytes())
				return
			}
		}
	}()
	return sampler
}

func (s *rssSampler) observe(current int64) {
	for {
		previous := s.peak.Load()
		if current <= previous || s.peak.CompareAndSwap(previous, current) {
			return
		}
	}
}

func (s *rssSampler) finish() int64 {
	close(s.stop)
	<-s.done
	return s.peak.Load()
}

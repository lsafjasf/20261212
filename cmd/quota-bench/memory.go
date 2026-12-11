package main

import (
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

type memorySampler struct {
	peakRSSBytes atomic.Int64
	stop         chan struct{}
	done         chan struct{}
}

func startMemorySampler(interval time.Duration) *memorySampler {
	s := &memorySampler{stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(s.done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		s.sample()
		for {
			select {
			case <-ticker.C:
				s.sample()
			case <-s.stop:
				s.sample()
				return
			}
		}
	}()
	return s
}

func (s *memorySampler) sample() {
	rss := readRSSBytes()
	for {
		current := s.peakRSSBytes.Load()
		if rss <= current || s.peakRSSBytes.CompareAndSwap(current, rss) {
			return
		}
	}
}

func (s *memorySampler) Stop() int64 {
	close(s.stop)
	<-s.done
	return s.peakRSSBytes.Load()
}

func readRSSBytes() int64 {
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
		kib, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			return 0
		}
		return kib * 1024
	}
	return 0
}

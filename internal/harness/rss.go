package harness

import (
	"sync/atomic"
	"time"

	"allocpools/internal/pool"
)

type rssSampler struct {
	stop chan struct{}
	done chan struct{}
	peak atomic.Int64
}

func startRSSSampler() *rssSampler {
	s := &rssSampler{
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}
	s.peak.Store(pool.RSSBytes())
	go func() {
		defer close(s.done)
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				current := pool.RSSBytes()
				for {
					previous := s.peak.Load()
					if current <= previous || s.peak.CompareAndSwap(previous, current) {
						break
					}
				}
			case <-s.stop:
				current := pool.RSSBytes()
				for {
					previous := s.peak.Load()
					if current <= previous || s.peak.CompareAndSwap(previous, current) {
						return
					}
				}
			}
		}
	}()
	return s
}

func (s *rssSampler) finish() int64 {
	close(s.stop)
	<-s.done
	return s.peak.Load()
}

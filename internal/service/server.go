package service

import (
	"sync"
	"sync/atomic"
	"time"

	"allocpools/internal/content"
	"allocpools/internal/pool"
)

const (
	defaultTTL   = 2 * time.Minute
	maxTTL       = 24 * time.Hour
	reaperPeriod = 500 * time.Millisecond
)

type object struct {
	allocation *pool.Allocation
	seed       uint64
	checksum   uint64
	createdAt  time.Time
	expiresAt  time.Time
}

// Server keeps live allocations addressable by ID so HTTP clients can fetch
// the original bytes before and after a gear shift.
type Server struct {
	pool *pool.Pool

	mu      sync.RWMutex
	objects map[uint64]*object

	seedSeq atomic.Uint64
	started time.Time
	stop    chan struct{}
	done    chan struct{}
	once    sync.Once
}

func New(p *pool.Pool) *Server {
	s := &Server{
		pool:    p,
		objects: make(map[uint64]*object),
		started: time.Now(),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	go s.reap()
	return s
}

func (s *Server) Pool() *pool.Pool {
	return s.pool
}

func (s *Server) allocate(size int, seed uint64, ttl, wait time.Duration) (*object, error) {
	if ttl <= 0 {
		ttl = defaultTTL
	}
	if ttl > maxTTL {
		ttl = maxTTL
	}
	allocation, err := s.pool.Allocate(size, wait)
	if err != nil {
		return nil, err
	}
	if seed == 0 {
		seed = s.seedSeq.Add(1) ^ uint64(time.Now().UnixNano())
	}
	content.Fill(allocation.Data, seed)
	now := time.Now()
	o := &object{
		allocation: allocation,
		seed:       seed,
		checksum:   content.Checksum(allocation.Data),
		createdAt:  now,
		expiresAt:  now.Add(ttl),
	}
	s.mu.Lock()
	s.objects[allocation.ID()] = o
	s.mu.Unlock()
	return o, nil
}

func (s *Server) releaseObject(id uint64) bool {
	s.mu.Lock()
	o, ok := s.objects[id]
	if ok {
		delete(s.objects, id)
	}
	s.mu.Unlock()
	if ok {
		_ = o.allocation.Release()
	}
	return ok
}

func (s *Server) objectCount() int {
	s.mu.RLock()
	count := len(s.objects)
	s.mu.RUnlock()
	return count
}

func (s *Server) reap() {
	defer close(s.done)
	ticker := time.NewTicker(reaperPeriod)
	defer ticker.Stop()
	for {
		select {
		case now := <-ticker.C:
			var expired []*object
			s.mu.Lock()
			for id, o := range s.objects {
				if !now.Before(o.expiresAt) {
					delete(s.objects, id)
					expired = append(expired, o)
				}
			}
			s.mu.Unlock()
			for _, o := range expired {
				_ = o.allocation.Release()
			}
		case <-s.stop:
			return
		}
	}
}

func (s *Server) Close() {
	s.once.Do(func() {
		close(s.stop)
		<-s.done
		s.mu.Lock()
		remaining := make([]*object, 0, len(s.objects))
		for id, o := range s.objects {
			delete(s.objects, id)
			remaining = append(remaining, o)
		}
		s.mu.Unlock()
		for _, o := range remaining {
			_ = o.allocation.Release()
		}
		s.pool.Close()
	})
}

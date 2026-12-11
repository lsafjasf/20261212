package service

import (
	"net/http"
	"sync"
	"time"

	"fallbackread/internal/engine"
	"fallbackread/internal/storage"
)

// MaxOnlineRead caps an interactive read so the online lane stays small.
const MaxOnlineRead = int64(64 << 10)

// DefaultScanIdle is how long an untouched scan session is retained.
const DefaultScanIdle = 2 * time.Minute

type scanSession struct {
	scanner *engine.Scanner
	expires time.Time
}

// Server exposes the read engine over HTTP.
type Server struct {
	engine *engine.Engine
	table  *storage.ExtentTable
	mux    *http.ServeMux

	scanMu      sync.Mutex
	scans       map[string]*scanSession
	nextScanID  uint64
	scanIdle    time.Duration
	janitorStop chan struct{}
}

// New wires handlers around an engine and starts the session janitor.
func New(eng *engine.Engine, table *storage.ExtentTable) *Server {
	server := &Server{
		engine:      eng,
		table:       table,
		mux:         http.NewServeMux(),
		scans:       make(map[string]*scanSession),
		scanIdle:    DefaultScanIdle,
		janitorStop: make(chan struct{}),
	}
	server.routes()
	go server.runJanitor()
	return server
}

// Handler exposes the routed HTTP handler.
func (s *Server) Handler() http.Handler { return s.mux }

// Close stops background janitor work.
func (s *Server) Close() { close(s.janitorStop) }

func (s *Server) runJanitor() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			s.dropIdle()
		case <-s.janitorStop:
			return
		}
	}
}

func (s *Server) dropIdle() {
	now := time.Now()
	s.scanMu.Lock()
	defer s.scanMu.Unlock()
	for id, session := range s.scans {
		if now.After(session.expires) {
			delete(s.scans, id)
		}
	}
}

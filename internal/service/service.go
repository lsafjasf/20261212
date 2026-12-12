package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"stackbudget/internal/budget"
	"stackbudget/internal/protocol"
)

const DefaultBudgetBytes int64 = 512 << 20

type Config struct {
	BudgetBytes      int64
	Listen           string
	Control          string
	Shares           budget.Shares
	Adaptive         bool
	RebalanceEvery   time.Duration
	LowPriorityWait  time.Duration
	HighPriorityWait time.Duration
}

func DefaultConfig() Config {
	return Config{
		BudgetBytes:      DefaultBudgetBytes,
		Listen:           "unix:///tmp/stackbudget.sock",
		Control:          "127.0.0.1:19097",
		Shares:           budget.DefaultShares(),
		Adaptive:         true,
		RebalanceEvery:   time.Second,
		LowPriorityWait:  budget.MaxLowPriorityDelay,
		HighPriorityWait: 30 * time.Second,
	}
}

type ConnectionsStats struct {
	Active int64 `json:"active"`
	Peak   int64 `json:"peak"`
}

type RequestStats struct {
	Total       uint64 `json:"total"`
	OK          uint64 `json:"ok"`
	Timeout     uint64 `json:"timeout"`
	Unavailable uint64 `json:"unavailable"`
	Bad         uint64 `json:"bad"`
}

type Stats struct {
	UptimeSeconds float64            `json:"uptime_seconds"`
	Connections   ConnectionsStats   `json:"connections"`
	Requests      RequestStats       `json:"requests"`
	Budget        budget.Snapshot    `json:"budget"`
	Memory        MemorySnapshot     `json:"memory"`
	Shares        map[string]float64 `json:"shares"`
	Adaptive      bool               `json:"adaptive"`
}

type Service struct {
	cfg      Config
	manager  *budget.Manager
	memory   memoryTracker
	started  time.Time
	stop     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup

	activeConns atomic.Int64
	peakConns   atomic.Int64
	total       atomic.Uint64
	ok          atomic.Uint64
	timeouts    atomic.Uint64
	unavailable atomic.Uint64
	bad         atomic.Uint64
	demand      [3]atomic.Uint64

	policyMu sync.RWMutex
	shares   budget.Shares
	adaptive bool

	connMu sync.Mutex
	conns  map[net.Conn]struct{}
}

func New(cfg Config) (*Service, error) {
	if cfg.BudgetBytes <= 0 {
		cfg.BudgetBytes = DefaultBudgetBytes
	}
	if cfg.Listen == "" {
		cfg.Listen = DefaultConfig().Listen
	}
	if cfg.LowPriorityWait <= 0 {
		cfg.LowPriorityWait = budget.MaxLowPriorityDelay
	}
	if cfg.HighPriorityWait <= 0 {
		cfg.HighPriorityWait = 30 * time.Second
	}
	if cfg.RebalanceEvery <= 0 {
		cfg.RebalanceEvery = time.Second
	}
	if cfg.Shares == (budget.Shares{}) {
		cfg.Shares = budget.DefaultShares()
	}
	manager, err := budget.New(cfg.BudgetBytes, cfg.Shares)
	if err != nil {
		return nil, err
	}
	return &Service{
		cfg:      cfg,
		manager:  manager,
		started:  time.Now(),
		stop:     make(chan struct{}),
		shares:   cfg.Shares,
		adaptive: cfg.Adaptive,
		conns:    make(map[net.Conn]struct{}),
	}, nil
}

func (s *Service) Run(ctx context.Context) error {
	listener, cleanup, err := listen(s.cfg.Listen)
	if err != nil {
		return err
	}
	defer cleanup()

	var control *http.Server
	if s.cfg.Control != "" {
		control = s.startControl()
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.memory.run(s.stop)
	}()
	if s.adaptive {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.rebalanceLoop()
		}()
	}

	acceptErr := make(chan error, 1)
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		acceptErr <- s.acceptLoop(listener)
	}()

	var runErr error
	select {
	case <-ctx.Done():
	case err := <-acceptErr:
		if err != nil && !errors.Is(err, net.ErrClosed) {
			runErr = err
		}
	}
	s.shutdown(control, listener)
	return runErr
}

func (s *Service) shutdown(control *http.Server, listener net.Listener) {
	s.stopOnce.Do(func() {
		close(s.stop)
		_ = listener.Close()
		s.manager.Close()
		s.connMu.Lock()
		for conn := range s.conns {
			_ = conn.Close()
		}
		s.connMu.Unlock()
		if control != nil {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			_ = control.Shutdown(ctx)
			cancel()
		}
	})
	s.wg.Wait()
}

func listen(address string) (net.Listener, func(), error) {
	switch {
	case strings.HasPrefix(address, "unix://"):
		path := strings.TrimPrefix(address, "unix://")
		_ = os.Remove(path)
		ln, err := net.Listen("unix", path)
		return ln, func() { _ = os.Remove(path) }, err
	case strings.HasPrefix(address, "unix:"):
		path := strings.TrimPrefix(address, "unix:")
		_ = os.Remove(path)
		ln, err := net.Listen("unix", path)
		return ln, func() { _ = os.Remove(path) }, err
	case strings.HasPrefix(address, "tcp://"):
		address = strings.TrimPrefix(address, "tcp://")
	}
	ln, err := net.Listen("tcp", address)
	return ln, func() {}, err
}

func (s *Service) acceptLoop(listener net.Listener) error {
	for {
		conn, err := listener.Accept()
		if err != nil {
			return err
		}
		s.trackConn(conn)
		active := s.activeConns.Add(1)
		updatePeak(&s.peakConns, active)
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer s.untrackConn(conn)
			defer s.activeConns.Add(-1)
			s.serveConn(conn)
		}()
	}
}

func (s *Service) trackConn(conn net.Conn) {
	s.connMu.Lock()
	s.conns[conn] = struct{}{}
	s.connMu.Unlock()
}

func (s *Service) untrackConn(conn net.Conn) {
	s.connMu.Lock()
	delete(s.conns, conn)
	s.connMu.Unlock()
}

func updatePeak(target *atomic.Int64, value int64) {
	for {
		old := target.Load()
		if value <= old || target.CompareAndSwap(old, value) {
			return
		}
	}
}

func (s *Service) rebalanceLoop() {
	ticker := time.NewTicker(s.cfg.RebalanceEvery)
	defer ticker.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-ticker.C:
			s.rebalanceFromDemand()
		}
	}
}

func (s *Service) rebalanceFromDemand() {
	var observed [3]float64
	var total uint64
	for i := range observed {
		observed[i] = float64(s.demand[i].Swap(0))
		total += uint64(observed[i])
	}
	if total == 0 {
		return
	}
	for i := range observed {
		observed[i] /= float64(total)
	}
	s.policyMu.Lock()
	if !s.adaptive {
		s.policyMu.Unlock()
		return
	}
	next := s.shares
	for i := range next {
		next[i] = 0.70*next[i] + 0.30*observed[i]
		if next[i] < 0.01 {
			next[i] = 0.01
		}
	}
	if _, err := next.Normalize(); err == nil {
		_, _ = s.manager.Rebalance(next)
		s.shares = next
	}
	s.policyMu.Unlock()
}

func (s *Service) SetBudget(shares budget.Shares, adaptive *bool) (budget.Snapshot, error) {
	normalized, err := shares.Normalize()
	if err != nil {
		return budget.Snapshot{}, err
	}
	s.policyMu.Lock()
	defer s.policyMu.Unlock()
	snap, err := s.manager.Rebalance(normalized)
	if err != nil {
		return budget.Snapshot{}, err
	}
	s.shares = normalized
	if adaptive != nil {
		s.adaptive = *adaptive
	}
	return snap, nil
}

func (s *Service) Stats() Stats {
	s.policyMu.RLock()
	shares := s.shares
	adaptive := s.adaptive
	s.policyMu.RUnlock()
	names := [3]string{"compact", "standard", "deep"}
	shareMap := make(map[string]float64, len(names))
	for i, name := range names {
		shareMap[name] = shares[i]
	}
	return Stats{
		UptimeSeconds: time.Since(s.started).Seconds(),
		Connections: ConnectionsStats{
			Active: s.activeConns.Load(),
			Peak:   s.peakConns.Load(),
		},
		Requests: RequestStats{
			Total:       s.total.Load(),
			OK:          s.ok.Load(),
			Timeout:     s.timeouts.Load(),
			Unavailable: s.unavailable.Load(),
			Bad:         s.bad.Load(),
		},
		Budget:   s.manager.Snapshot(),
		Memory:   s.memory.snapshot(),
		Shares:   shareMap,
		Adaptive: adaptive,
	}
}

func (s *Service) serveConn(conn net.Conn) {
	defer conn.Close()
	var frame [protocol.FrameSize]byte
	var encoded [protocol.FrameSize]byte
	for {
		if _, err := io.ReadFull(conn, frame[:]); err != nil {
			return
		}
		req, err := protocol.DecodeRequest(frame[:])
		if err != nil {
			s.bad.Add(1)
			return
		}
		resp := protocol.Response{
			Priority: req.Priority,
			Class:    req.Class,
			ID:       req.ID,
		}
		switch req.Opcode {
		case protocol.OpNoop:
			resp.Status = protocol.StatusOK
		case protocol.OpClose:
			resp.Status = protocol.StatusOK
			_ = writeResponse(conn, encoded[:], resp)
			return
		case protocol.OpWork:
			started := time.Now()
			resp = s.execute(req, started)
		}
		if err := writeResponse(conn, encoded[:], resp); err != nil {
			return
		}
	}
}

func (s *Service) execute(req protocol.Request, started time.Time) protocol.Response {
	s.total.Add(1)
	s.demand[req.Class].Add(1)
	wait := s.cfg.HighPriorityWait
	if req.Priority == budget.Low {
		wait = s.cfg.LowPriorityWait
	}
	lease, err := s.manager.Acquire(req.Class, req.Priority, wait)
	resp := protocol.Response{Priority: req.Priority, Class: req.Class, ID: req.ID}
	if err != nil {
		switch {
		case errors.Is(err, budget.ErrTimeout):
			s.timeouts.Add(1)
			resp.Status = protocol.StatusTimeout
		case errors.Is(err, budget.ErrClosed):
			s.unavailable.Add(1)
			resp.Status = protocol.StatusUnavailable
		default:
			s.unavailable.Add(1)
			resp.Status = protocol.StatusUnavailable
		}
		resp.LatencyNS = uint64(time.Since(started))
		return resp
	}
	defer lease.Release()
	resp.LeaseBytes = uint32(lease.Bytes())
	touchStack(req.Class, req.Depth)
	if req.WorkUS > 0 {
		time.Sleep(time.Duration(req.WorkUS) * time.Microsecond)
	}
	s.ok.Add(1)
	resp.Status = protocol.StatusOK
	resp.LatencyNS = uint64(time.Since(started))
	return resp
}

func writeResponse(conn net.Conn, frame []byte, resp protocol.Response) error {
	if err := resp.Encode(frame); err != nil {
		return err
	}
	_, err := conn.Write(frame)
	return err
}

var maxStackDepth = [3]int{3, 12, 40}

//go:noinline
func touchStack(class budget.Class, depth uint8) {
	limit := maxStackDepth[class]
	if int(depth) > limit {
		depth = uint8(limit)
	}
	var page [512]byte
	idx := int(depth) * 7
	page[idx&511] = byte(depth)
	if depth > 0 {
		touchStack(class, depth-1)
	}
	if page[idx&511] == 0xff && depth == 255 {
		panic("unreachable stack probe")
	}
}

func (s *Service) startControl() *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, s.Stats())
	})
	mux.HandleFunc("/budget", s.handleBudget)
	server := &http.Server{
		Addr:              s.cfg.Control,
		Handler:           mux,
		ReadHeaderTimeout: 2 * time.Second,
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			fmt.Fprintf(os.Stderr, "control server: %v\n", err)
		}
	}()
	return server
}

type budgetUpdate struct {
	Shares   map[string]float64 `json:"shares"`
	Adaptive *bool              `json:"adaptive"`
}

func (s *Service) handleBudget(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		stats := s.Stats()
		writeJSON(w, map[string]any{
			"shares":   stats.Shares,
			"adaptive": stats.Adaptive,
			"budget":   stats.Budget,
		})
		return
	}
	if r.Method != http.MethodPut {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var update budgetUpdate
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&update); err != nil {
		http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
		return
	}
	s.policyMu.RLock()
	shares := s.shares
	s.policyMu.RUnlock()
	for name, value := range update.Shares {
		class, err := budget.ParseClass(name)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		shares[class] = value
	}
	snap, err := s.SetBudget(shares, update.Adaptive)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, snap)
}

func writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	_ = encoder.Encode(value)
}

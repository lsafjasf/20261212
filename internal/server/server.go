package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"fdguard/internal/fdguard"
	"fdguard/internal/observe"
)

type Config struct {
	FileRoot string
	Governor *fdguard.Governor
	Metrics  *observe.Metrics
}

type Service struct {
	root     *os.Root
	governor *fdguard.Governor
	metrics  *observe.Metrics
	mux      *http.ServeMux
}

func New(cfg Config) (*Service, error) {
	if cfg.Governor == nil {
		return nil, errors.New("governor is required")
	}
	if cfg.Metrics == nil {
		cfg.Metrics = observe.New()
	}
	if cfg.FileRoot == "" {
		cfg.FileRoot = "."
	}
	root, err := os.OpenRoot(cfg.FileRoot)
	if err != nil {
		return nil, fmt.Errorf("open file root: %w", err)
	}
	s := &Service{
		root:     root,
		governor: cfg.Governor,
		metrics:  cfg.Metrics,
		mux:      http.NewServeMux(),
	}
	s.routes()
	return s, nil
}

func (s *Service) Handler() http.Handler {
	return s.mux
}

func (s *Service) Close() error {
	return s.root.Close()
}

func (s *Service) routes() {
	s.mux.HandleFunc("GET /", s.handleInfo)
	s.mux.HandleFunc("GET /health", s.handleHealth)
	s.mux.HandleFunc("GET /healthz", s.handleHealth)
	s.mux.HandleFunc("GET /readyz", s.handleHealth)
	s.mux.HandleFunc("GET /metrics", s.handleMetrics)
	s.mux.HandleFunc("GET /stats", s.handleStats)
	s.mux.HandleFunc("GET /files", s.handleFile)
	s.mux.HandleFunc("GET /files/", s.handleFile)
	s.mux.HandleFunc("GET /open", s.handleFile)
	s.mux.HandleFunc("GET /v1/files", s.handleFile)
}

func (s *Service) handleInfo(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"service": "fdguard",
		"endpoints": []string{
			"GET /healthz", "GET /readyz", "GET /metrics", "GET /stats",
			"GET /files?path=FILE&priority=high|low",
		},
	})
}

func (s *Service) handleHealth(w http.ResponseWriter, r *http.Request) {
	stats := s.governor.Stats()
	status := http.StatusOK
	state := "ok"
	if stats.CapFDs <= stats.BaselineFDs {
		status = http.StatusServiceUnavailable
		state = "no_fd_headroom"
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":   state,
		"baseline": stats.BaselineFDs,
		"cap":      stats.CapFDs,
		"current":  stats.SampledFDs,
	})
}

func (s *Service) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprint(w, s.metrics.Prometheus(s.governor.Stats()))
}

type statsResponse struct {
	Healthy struct {
		Attempts         uint64  `json:"attempts"`
		OpenFailures     uint64  `json:"open_failures"`
		OpenFailureRatio float64 `json:"open_failure_ratio"`
		P99Millis        float64 `json:"p99_ms"`
		MaxMillis        float64 `json:"max_ms"`
	} `json:"healthy"`
	FDs struct {
		Baseline     int     `json:"baseline"`
		Cap          int     `json:"cap"`
		Current      int     `json:"current"`
		Estimated    int     `json:"estimated"`
		Peak         int     `json:"peak"`
		PeakRatio    float64 `json:"peak_ratio"`
		External     int     `json:"external"`
		HighReserve  int     `json:"high_reserve"`
		MaxConns     int     `json:"max_connections"`
		ActiveConns  int     `json:"active_connections"`
		HandlesInUse int     `json:"handles_in_use"`
	} `json:"fds"`
	Priority struct {
		HighOpens        uint64 `json:"high_opens"`
		LowOpens         uint64 `json:"low_opens"`
		HighFailures     uint64 `json:"high_failures"`
		LowFailures      uint64 `json:"low_failures"`
		LowDeferred      uint64 `json:"low_deferred"`
		WaitingHigh      int    `json:"waiting_high"`
		WaitingLow       int    `json:"waiting_low"`
		HTTPLowDeferred  uint64 `json:"http_low_deferred"`
		HTTPLowOpenFails uint64 `json:"http_low_open_failures"`
	} `json:"priority"`
}

func (s *Service) handleStats(w http.ResponseWriter, r *http.Request) {
	gs := s.governor.Stats()
	snapshot := s.metrics.Snapshot()
	var response statsResponse
	response.Healthy.Attempts = snapshot.HealthyAttempts
	response.Healthy.OpenFailures = snapshot.HealthyOpenFailures
	response.Healthy.OpenFailureRatio = snapshot.HealthyOpenFailureRatio
	response.Healthy.P99Millis = snapshot.HealthyP99Millis
	response.Healthy.MaxMillis = snapshot.LongestHealthyMillis
	response.FDs.Baseline = gs.BaselineFDs
	response.FDs.Cap = gs.CapFDs
	response.FDs.Current = gs.SampledFDs
	response.FDs.Estimated = gs.EstimatedFDs
	response.FDs.Peak = gs.PeakFDs
	response.FDs.PeakRatio = gs.PeakRatio
	response.FDs.External = gs.ExternalFDs
	response.FDs.HighReserve = gs.HighReserve
	response.FDs.MaxConns = gs.MaxConnections
	response.FDs.ActiveConns = gs.ActiveConns
	response.FDs.HandlesInUse = gs.HandlesInUse
	response.Priority.HighOpens = gs.HighOpens
	response.Priority.LowOpens = gs.LowOpens
	response.Priority.HighFailures = gs.HighFailures
	response.Priority.LowFailures = gs.LowFailures
	response.Priority.LowDeferred = gs.LowDeferred
	response.Priority.WaitingHigh = gs.WaitingHigh
	response.Priority.WaitingLow = gs.WaitingLow
	response.Priority.HTTPLowDeferred = snapshot.LowDeferred
	response.Priority.HTTPLowOpenFails = snapshot.LowOpenFailures
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(response)
}

func (s *Service) handleFile(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	priority := requestPriority(r)
	if priority == fdguard.PriorityLow {
		w.Header().Set("Connection", "close")
	}

	rel, err := requestPath(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if priority == fdguard.PriorityLow && s.governor.LowPriorityShouldDefer() {
		s.metrics.ObserveLowOpenFailure(true)
		s.governor.RecordLowDeferral()
		w.Header().Set("Retry-After", "1")
		writeOpenError(w, http.StatusTooManyRequests, fdguard.ErrDeferred)
		return
	}
	if delay := queryMillis(r, "delay_ms", 10*time.Second); delay > 0 {
		if !sleepContext(r, delay) {
			return
		}
	}
	openFailed := false
	if priority == fdguard.PriorityHigh {
		defer func() {
			s.metrics.ObserveHealthy(time.Since(started), openFailed)
		}()
	}

	lease, err := s.governor.OpenFile(r.Context(), priority, func() (*os.File, error) {
		return s.root.Open(filepath.FromSlash(rel))
	})
	if err != nil {
		openFailed = true
		status, deferred := classifyOpenError(err)
		if priority == fdguard.PriorityHigh {
			writeOpenError(w, status, err)
		} else {
			s.metrics.ObserveLowOpenFailure(deferred)
			if deferred {
				w.Header().Set("Retry-After", "1")
			}
			writeOpenError(w, status, err)
		}
		return
	}
	defer lease.Close()

	w.Header().Set("X-FD-Priority", priorityName(priority))
	if hold := queryMillis(r, "hold_ms", 10*time.Second); hold > 0 {
		if !sleepContext(r, hold) {
			return
		}
	}
	if info, statErr := lease.Stat(); statErr == nil {
		if info.Mode().IsRegular() {
			w.Header().Set("Content-Length", fmt.Sprintf("%d", info.Size()))
		}
		w.Header().Set("Last-Modified", info.ModTime().UTC().Format(http.TimeFormat))
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = io.Copy(w, lease)
}

func priorityName(priority fdguard.Priority) string {
	if priority == fdguard.PriorityLow {
		return "low"
	}
	return "high"
}

func requestPriority(r *http.Request) fdguard.Priority {
	if value := r.URL.Query().Get("priority"); value != "" {
		return fdguard.ParsePriority(value)
	}
	if value := r.Header.Get("X-Request-Priority"); value != "" {
		return fdguard.ParsePriority(value)
	}
	return fdguard.PriorityHigh
}

func requestPath(r *http.Request) (string, error) {
	if value := r.URL.Query().Get("path"); value != "" {
		return normalizeRelativePath(value)
	}
	if strings.HasPrefix(r.URL.Path, "/files/") {
		return normalizeRelativePath(strings.TrimPrefix(r.URL.Path, "/files/"))
	}
	return "", errors.New("missing path")
}

func normalizeRelativePath(value string) (string, error) {
	value = filepath.ToSlash(strings.TrimSpace(value))
	value = strings.TrimPrefix(value, "/")
	cleaned := filepath.ToSlash(filepath.Clean(filepath.FromSlash(value)))
	if cleaned == "." || cleaned == "" || strings.HasPrefix(cleaned, "../") || cleaned == ".." {
		return "", errors.New("invalid path")
	}
	return cleaned, nil
}

func queryMillis(r *http.Request, key string, max time.Duration) time.Duration {
	value := r.URL.Query().Get(key)
	if value == "" {
		return 0
	}
	millis, err := strconv.ParseInt(value, 10, 64)
	if err != nil || millis <= 0 {
		return 0
	}
	if max > 0 && millis > int64(max/time.Millisecond) {
		return max
	}
	return time.Duration(millis) * time.Millisecond
}

func sleepContext(r *http.Request, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-r.Context().Done():
		return false
	case <-timer.C:
		return true
	}
}

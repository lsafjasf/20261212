package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"allocpools/internal/content"
	"allocpools/internal/pool"
)

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	defer func() {
		if recovered := recover(); recovered != nil {
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("internal error: %v", recovered))
		}
	}()
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	path := r.URL.Path
	switch {
	case path == "/healthz":
		s.handleHealth(w, r)
	case path == "/v1/allocate":
		s.handleAllocate(w, r)
	case path == "/v1/release":
		s.handleRelease(w, r)
	case path == "/v1/reconfigure":
		s.handleReconfigure(w, r)
	case path == "/v1/stats":
		s.handleStats(w, r)
	case strings.HasPrefix(path, "/v1/objects/"):
		s.handleObject(w, r)
	case strings.HasPrefix(path, "/v1/verify/"):
		s.handleVerify(w, r)
	default:
		writeError(w, http.StatusNotFound, "not found")
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
}

type allocateRequest struct {
	Size   int     `json:"size"`
	Seed   *uint64 `json:"seed,omitempty"`
	TTLMS  *int64  `json:"ttl_ms,omitempty"`
	WaitMS *int64  `json:"wait_ms,omitempty"`
}

func (s *Server) handleAllocate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w, http.MethodPost)
		return
	}
	var request allocateRequest
	if err := decodeJSON(w, r, &request); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	ttl := defaultTTL
	if request.TTLMS != nil {
		ttl = time.Duration(*request.TTLMS) * time.Millisecond
	}
	wait := pool.DefaultWait
	if request.WaitMS != nil {
		wait = time.Duration(*request.WaitMS) * time.Millisecond
	}
	seed := uint64(0)
	if request.Seed != nil {
		seed = *request.Seed
	}

	o, err := s.allocate(request.Size, seed, ttl, wait)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, pool.ErrCapacity) || errors.Is(err, pool.ErrClosed) {
			status = http.StatusServiceUnavailable
		}
		writeError(w, status, err.Error())
		return
	}
	w.Header().Set("Location", fmt.Sprintf("/v1/objects/%d", o.allocation.ID()))
	writeJSON(w, http.StatusCreated, map[string]any{
		"id":            o.allocation.ID(),
		"size":          o.allocation.Size(),
		"zone":          o.allocation.Zone().String(),
		"generation":    o.allocation.Generation(),
		"seed":          o.seed,
		"checksum":      fmt.Sprintf("%016x", o.checksum),
		"expires_in_ms": time.Until(o.expiresAt).Milliseconds(),
	})
}

type releaseRequest struct {
	ID uint64 `json:"id"`
}

func (s *Server) handleRelease(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w, http.MethodPost)
		return
	}
	var request releaseRequest
	if err := decodeJSON(w, r, &request); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if !s.releaseObject(request.ID) {
		writeError(w, http.StatusNotFound, "object not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"released": true, "id": request.ID})
}

type reconfigureRequest struct {
	SmallCapacity     *int64 `json:"small_capacity,omitempty"`
	LargeCapacity     *int64 `json:"large_capacity,omitempty"`
	SmallThreshold    *int   `json:"small_threshold,omitempty"`
	CommittedCapacity *int64 `json:"committed_capacity,omitempty"`
}

func (s *Server) handleReconfigure(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w, http.MethodPost)
		return
	}
	var request reconfigureRequest
	if err := decodeJSON(w, r, &request); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	cfg := s.pool.Stats().Config
	if request.SmallCapacity != nil {
		cfg.SmallCapacity = *request.SmallCapacity
	}
	if request.LargeCapacity != nil {
		cfg.LargeCapacity = *request.LargeCapacity
	}
	if request.SmallThreshold != nil {
		cfg.SmallThreshold = *request.SmallThreshold
	}
	if request.CommittedCapacity != nil {
		cfg.CommittedCapacity = *request.CommittedCapacity
	}
	generation, err := s.pool.Reconfigure(cfg)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, pool.ErrClosed) {
			status = http.StatusServiceUnavailable
		}
		writeError(w, status, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"generation":      generation,
		"small_capacity":  cfg.SmallCapacity,
		"large_capacity":  cfg.LargeCapacity,
		"small_threshold": cfg.SmallThreshold,
	})
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"pool":            s.pool.Stats(),
		"rss_bytes":       pool.RSSBytes(),
		"objects":         s.objectCount(),
		"uptime_ms":       time.Since(s.started).Milliseconds(),
		"rss_limit_bytes": 640 << 20,
	})
}

func (s *Server) handleObject(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	id, ok := parseObjectID(r.URL.Path, "/v1/objects/")
	if !ok {
		writeError(w, http.StatusBadRequest, "invalid object id")
		return
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	o, ok := s.objects[id]
	if !ok {
		writeError(w, http.StatusNotFound, "object not found")
		return
	}
	data := o.allocation.Data
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.Header().Set("ETag", fmt.Sprintf("\"%016x\"", o.checksum))
	w.Header().Set("X-Generation", strconv.FormatUint(o.allocation.Generation(), 10))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(data)
	}
}

func (s *Server) handleVerify(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	id, ok := parseObjectID(r.URL.Path, "/v1/verify/")
	if !ok {
		writeError(w, http.StatusBadRequest, "invalid object id")
		return
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	o, ok := s.objects[id]
	if !ok {
		writeError(w, http.StatusNotFound, "object not found")
		return
	}
	requested := r.URL.Query().Get("checksum")
	checksum := content.Checksum(o.allocation.Data)
	valid := checksum == o.checksum && content.Verify(o.allocation.Data, o.seed)
	if requested != "" {
		valid = valid && requested == fmt.Sprintf("%016x", checksum)
	}
	status := http.StatusOK
	if !valid {
		status = http.StatusConflict
	}
	writeJSON(w, status, map[string]any{
		"valid":      valid,
		"id":         id,
		"generation": o.allocation.Generation(),
		"checksum":   fmt.Sprintf("%016x", checksum),
	})
}

func parseObjectID(path, prefix string) (uint64, bool) {
	value := strings.TrimPrefix(path, prefix)
	if value == "" || strings.Contains(value, "/") {
		return 0, false
	}
	id, err := strconv.ParseUint(value, 10, 64)
	return id, err == nil
}

func decodeJSON(w http.ResponseWriter, r *http.Request, destination any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	decoder := json.NewDecoder(r.Body)
	if err := decoder.Decode(destination); err != nil {
		return fmt.Errorf("invalid JSON body: %w", err)
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	encoded, err := json.Marshal(value)
	if err != nil {
		http.Error(w, "encoding error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(encoded)))
	w.WriteHeader(status)
	_, _ = w.Write(encoded)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]any{"error": message})
}

func methodNotAllowed(w http.ResponseWriter, allowed string) {
	w.Header().Set("Allow", allowed)
	writeError(w, http.StatusMethodNotAllowed, "method not allowed")
}

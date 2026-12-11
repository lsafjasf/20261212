package service

import (
	"encoding/json"
	"errors"
	"net/http"

	"fallbackread/internal/engine"
	"fallbackread/internal/storage"
)

func (s *Server) routes() {
	s.mux.HandleFunc("GET /v1/volume", s.handleVolume)
	s.mux.HandleFunc("GET /v1/read", s.handleRead)
	s.mux.HandleFunc("POST /v1/scans", s.handleScanCreate)
	s.mux.HandleFunc("POST /v1/scans/next", s.handleScanNext)
	s.mux.HandleFunc("DELETE /v1/scans", s.handleScanDelete)
	s.mux.HandleFunc("GET /v1/mode", s.handleModeGet)
	s.mux.HandleFunc("POST /v1/mode", s.handleModeSet)
	s.mux.HandleFunc("GET /v1/stats", s.handleStats)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]string{"error": code, "message": message})
}

func mapError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, storage.ErrUnsupportedAlignment):
		writeError(w, http.StatusConflict, "unsupported_alignment", err.Error())
	case errors.Is(err, storage.ErrOutOfRange):
		writeError(w, http.StatusRequestedRangeNotSatisfiable, "out_of_range", err.Error())
	case errors.Is(err, storage.ErrMemoryBudget):
		writeError(w, http.StatusInsufficientStorage, "memory_budget", err.Error())
	case errors.Is(err, engine.ErrUnknownMode):
		writeError(w, http.StatusBadRequest, "unknown_mode", err.Error())
	default:
		writeError(w, http.StatusInternalServerError, "internal", err.Error())
	}
}

func (s *Server) handleVolume(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"size":       s.table.Size(),
		"block_size": storage.BlockSize,
		"extents":    s.table.Size(),
	})
}

type modeResponse struct {
	Mode engine.Mode `json:"mode"`
}

func (s *Server) handleModeGet(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, modeResponse{Mode: s.engine.Mode()})
}

type modeRequest struct {
	Mode engine.Mode `json:"mode"`
}

func (s *Server) handleModeSet(w http.ResponseWriter, r *http.Request) {
	var request modeRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON body")
		return
	}
	if err := s.engine.SetMode(request.Mode); err != nil {
		mapError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, modeResponse{Mode: s.engine.Mode()})
}

func (s *Server) handleStats(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.engine.Snapshot())
}

func (s *Server) handleRead(w http.ResponseWriter, r *http.Request) {
	off, length, ok := parseRange(w, r)
	if !ok {
		return
	}
	if length > MaxOnlineRead {
		writeError(w, http.StatusBadRequest, "read_too_large", "online read exceeds 64 KiB")
		return
	}
	data, err := s.engine.ReadOnline(r.Context(), off, length)
	if err != nil {
		mapError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("X-Read-Offset", itoa(off))
	w.Header().Set("X-Read-Length", itoa(length))
	_, _ = w.Write(data)
}

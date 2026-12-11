package service

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/lsafjasf/20261212/clock"
)

const maxBodyBytes = 1 << 20

// Handler exposes the scheduler control plane and a small synchronous wakeup
// API. The scheduler can be shared with other in-process producers.
type Handler struct {
	scheduler *clock.Scheduler
	mux       *http.ServeMux
}

// New returns an HTTP handler backed by scheduler.
func New(scheduler *clock.Scheduler) *Handler {
	h := &Handler{scheduler: scheduler, mux: http.NewServeMux()}
	h.mux.HandleFunc("GET /healthz", h.health)
	h.mux.HandleFunc("GET /v1/mode", h.getMode)
	h.mux.HandleFunc("PUT /v1/mode", h.setMode)
	h.mux.HandleFunc("GET /v1/stats", h.getStats)
	h.mux.HandleFunc("POST /v1/wakeups", h.scheduleWakeup)
	h.mux.HandleFunc("POST /v1/wakeups/batch", h.scheduleBatch)
	return h
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mux.ServeHTTP(w, r)
}

func (h *Handler) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) getMode(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"mode": string(h.scheduler.Stats().Mode)})
}

func (h *Handler) setMode(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Mode clock.Mode `json:"mode"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if err := h.scheduler.SetMode(body.Mode); err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, clock.ErrClosed) {
			status = http.StatusServiceUnavailable
		}
		writeError(w, status, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"mode": string(body.Mode)})
}

func (h *Handler) getStats(w http.ResponseWriter, _ *http.Request) {
	stats := h.scheduler.Stats()
	writeJSON(w, http.StatusOK, stats)
}

func decodeJSON(w http.ResponseWriter, r *http.Request, target any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return errors.New("request body must contain one JSON object")
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

func parseDeadline(deadline time.Time, unixMS *int64) (time.Time, error) {
	if unixMS != nil {
		return time.UnixMilli(*unixMS), nil
	}
	if deadline.IsZero() {
		return time.Time{}, clock.ErrInvalidDeadline
	}
	return deadline, nil
}

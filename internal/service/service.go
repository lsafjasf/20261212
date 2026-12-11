package service

import (
	"encoding/json"
	"net/http"
	"strings"

	"patchgate/internal/gate"
)

type Service struct {
	manager    *gate.Manager
	adminToken string
	mux        *http.ServeMux
}

func New(manager *gate.Manager, adminToken string) *Service {
	s := &Service{manager: manager, adminToken: adminToken, mux: http.NewServeMux()}
	s.mux.HandleFunc("POST /v1/pricing", manager.Handle)
	s.mux.HandleFunc("GET /healthz", s.handleHealth)
	s.mux.HandleFunc("GET /admin/patch/status", s.guardAdmin(s.handleStatus))
	s.mux.HandleFunc("POST /admin/patch/accept", s.guardAdmin(s.handleAccept))
	s.mux.HandleFunc("POST /admin/patch/promote", s.guardAdmin(s.handlePromote))
	s.mux.HandleFunc("POST /admin/patch/rollback", s.guardAdmin(s.handleRollback))
	return s
}

func (s *Service) Handler() http.Handler {
	return s.mux
}

func (s *Service) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Service) handleStatus(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.manager.Status())
}

func (s *Service) handleAccept(w http.ResponseWriter, _ *http.Request) {
	status, err := s.manager.StartAcceptance()
	if err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusAccepted, status)
}

func (s *Service) handlePromote(w http.ResponseWriter, _ *http.Request) {
	status, err := s.manager.Promote()
	if err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, status)
}

func (s *Service) handleRollback(w http.ResponseWriter, _ *http.Request) {
	status, _, err := s.manager.Rollback()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"error": err.Error(), "status": status,
		})
		return
	}
	writeJSON(w, http.StatusOK, status)
}

func (s *Service) guardAdmin(next http.HandlerFunc) http.HandlerFunc {
	if s.adminToken == "" {
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) {
		got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if got != s.adminToken {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		next(w, r)
	}
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

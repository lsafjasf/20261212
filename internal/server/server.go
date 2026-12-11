package server

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/lsafjasf/20261212/internal/routing"
)

const maxRequestBody = 16 << 10

type Server struct {
	router     *routing.Router
	adminToken string
}

func New(router *routing.Router, adminToken string) (*Server, error) {
	if router == nil {
		return nil, fmt.Errorf("server: router is required")
	}
	if len(adminToken) < 16 {
		return nil, fmt.Errorf("server: admin token must be at least 16 characters")
	}
	return &Server{router: router, adminToken: adminToken}, nil
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	mux.HandleFunc("POST /v1/route", s.handleRoute)
	mux.HandleFunc("POST /admin/migrations", s.requireAdmin(s.handleBeginMigration))
	mux.HandleFunc("GET /admin/migrations/{tenant}", s.requireAdmin(s.handlePlan))
	mux.HandleFunc("POST /admin/migrations/{tenant}/commit", s.requireAdmin(s.handleCommit))
	mux.HandleFunc("POST /admin/migrations/{tenant}/abort", s.requireAdmin(s.handleAbort))
	mux.HandleFunc("POST /admin/migrations/{tenant}/migrate", s.requireAdmin(s.handleMigrate))
	mux.HandleFunc("POST /admin/migrations/{tenant}/complete", s.requireAdmin(s.handleComplete))
	return http.MaxBytesHandler(mux, maxRequestBody)
}

func (s *Server) requireAdmin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		header := r.Header.Get("Authorization")
		token, ok := strings.CutPrefix(header, "Bearer ")
		if !ok || subtle.ConstantTimeCompare([]byte(token), []byte(s.adminToken)) != 1 {
			writeError(w, http.StatusUnauthorized, "unauthorized", "admin authentication failed")
			return
		}
		next(w, r)
	}
}

type routeRequest struct {
	Token           string `json:"token"`
	PresentedDomain string `json:"presented_domain,omitempty"`
}

type routeResponse struct {
	TenantID     routing.TenantID    `json:"tenant_id"`
	PrincipalID  routing.PrincipalID `json:"principal_id"`
	SessionID    routing.SessionID   `json:"session_id"`
	AuthDomain   routing.DomainID    `json:"auth_domain"`
	Epoch        uint64              `json:"epoch"`
	SessionState string              `json:"session_state"`
}

func (s *Server) handleRoute(w http.ResponseWriter, r *http.Request) {
	if !requireJSON(w, r) {
		return
	}
	var request routeRequest
	if !decodeJSON(w, r, &request) {
		return
	}
	tenant := routing.TenantID(r.Header.Get("X-Tenant-ID"))
	result, err := s.router.Route(routing.RouteInput{
		Token:           request.Token,
		TenantID:        tenant,
		PresentedDomain: routing.DomainID(request.PresentedDomain),
	})
	if err != nil {
		writeRouterError(w, err)
		return
	}
	state := "pinned"
	if result.SessionCreated {
		state = "new"
	}
	writeJSON(w, http.StatusOK, routeResponse{
		TenantID:     result.TenantID,
		PrincipalID:  result.PrincipalID,
		SessionID:    result.SessionID,
		AuthDomain:   result.AuthDomain,
		Epoch:        result.Epoch,
		SessionState: state,
	})
}

type beginMigrationRequest struct {
	TenantID routing.TenantID `json:"tenant_id"`
	Source   routing.DomainID `json:"source_domain"`
	Target   routing.DomainID `json:"target_domain"`
}

func (s *Server) handleBeginMigration(w http.ResponseWriter, r *http.Request) {
	if !requireJSON(w, r) {
		return
	}
	var request beginMigrationRequest
	if !decodeJSON(w, r, &request) {
		return
	}
	plan, err := s.router.BeginMigration(request.TenantID, request.Source, request.Target)
	if err != nil {
		writeRouterError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, plan)
}

func (s *Server) handlePlan(w http.ResponseWriter, r *http.Request) {
	tenant := routing.TenantID(r.PathValue("tenant"))
	plan, ok := s.router.MigrationPlan(tenant)
	if !ok {
		writeRouterError(w, routing.ErrPlanNotFound)
		return
	}
	writeJSON(w, http.StatusOK, plan)
}

func (s *Server) handleCommit(w http.ResponseWriter, r *http.Request) {
	tenant := routing.TenantID(r.PathValue("tenant"))
	result, err := s.router.CommitMigration(tenant)
	if err != nil {
		writeRouterError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) handleAbort(w http.ResponseWriter, r *http.Request) {
	tenant := routing.TenantID(r.PathValue("tenant"))
	plan, err := s.router.AbortMigration(tenant)
	if err != nil {
		writeRouterError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, plan)
}

type migrateRequest struct {
	Workers int `json:"workers,omitempty"`
}

func (s *Server) handleMigrate(w http.ResponseWriter, r *http.Request) {
	if !requireJSON(w, r) {
		return
	}
	var request migrateRequest
	if r.ContentLength != 0 && !decodeJSON(w, r, &request) {
		return
	}
	tenant := routing.TenantID(r.PathValue("tenant"))
	result, err := s.router.MigrateTenant(r.Context(), tenant, request.Workers)
	if err != nil {
		writeRouterError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) handleComplete(w http.ResponseWriter, r *http.Request) {
	tenant := routing.TenantID(r.PathValue("tenant"))
	plan, err := s.router.CompleteMigration(tenant)
	if err != nil {
		writeRouterError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, plan)
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = s.router.Metrics().WriteTo(w)
}

func requireJSON(w http.ResponseWriter, r *http.Request) bool {
	contentType := r.Header.Get("Content-Type")
	if contentType != "" && !strings.HasPrefix(contentType, "application/json") {
		writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json")
		return false
	}
	return true
}

func decodeJSON(w http.ResponseWriter, r *http.Request, destination any) bool {
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "invalid JSON body")
		return false
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		writeError(w, http.StatusBadRequest, "invalid_json", "body must contain one JSON value")
		return false
	}
	return true
}

func writeRouterError(w http.ResponseWriter, err error) {
	status, code := routerErrorStatus(err)
	writeError(w, status, code, err.Error())
}

func routerErrorStatus(err error) (int, string) {
	switch {
	case errors.Is(err, routing.ErrInvalidToken), errors.Is(err, routing.ErrTokenExpired):
		return http.StatusUnauthorized, "invalid_token"
	case errors.Is(err, routing.ErrTenantMismatch):
		return http.StatusForbidden, "tenant_mismatch"
	case errors.Is(err, routing.ErrIdentityMismatch):
		return http.StatusForbidden, "identity_mismatch"
	case errors.Is(err, routing.ErrSessionDomainHop):
		return http.StatusConflict, "session_domain_hop"
	case errors.Is(err, routing.ErrSessionExpired):
		return http.StatusUnauthorized, "session_expired"
	case errors.Is(err, routing.ErrPlanNotFound):
		return http.StatusNotFound, "migration_not_found"
	case errors.Is(err, routing.ErrPlanConflict),
		errors.Is(err, routing.ErrPlanPhase),
		errors.Is(err, routing.ErrSourceSessionsExist):
		return http.StatusConflict, "migration_conflict"
	case errors.Is(err, routing.ErrUnknownDomain):
		return http.StatusBadRequest, "unknown_domain"
	default:
		return http.StatusBadRequest, "invalid_request"
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]string{"code": code, "error": message})
}

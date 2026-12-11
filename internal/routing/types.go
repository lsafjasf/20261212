package routing

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

type TenantID string
type PrincipalID string
type SessionID string
type DomainID string

func (id TenantID) String() string    { return string(id) }
func (id PrincipalID) String() string { return string(id) }
func (id SessionID) String() string   { return string(id) }
func (id DomainID) String() string    { return string(id) }

var (
	ErrInvalidRequest      = errors.New("routing: invalid request")
	ErrInvalidToken        = errors.New("routing: invalid token")
	ErrTokenExpired        = errors.New("routing: token expired")
	ErrTenantMismatch      = errors.New("routing: tenant mismatch")
	ErrIdentityMismatch    = errors.New("routing: tenant identity mismatch")
	ErrSessionExpired      = errors.New("routing: session expired")
	ErrSessionDomainHop    = errors.New("routing: session domain hop rejected")
	ErrUnknownDomain       = errors.New("routing: unknown authentication domain")
	ErrPlanNotFound        = errors.New("routing: migration plan not found")
	ErrPlanConflict        = errors.New("routing: migration plan conflict")
	ErrPlanPhase           = errors.New("routing: migration plan is in the wrong phase")
	ErrSourceSessionsExist = errors.New("routing: source-domain sessions still exist")
)

const (
	maxTenantLen    = 128
	maxPrincipalLen = 256
	maxSessionLen   = 256
	maxDomainLen    = 255
)

func validateID(kind, value string, max int) error {
	if value == "" || len(value) > max {
		return fmt.Errorf("%w: %s length must be 1..%d", ErrInvalidRequest, kind, max)
	}
	if strings.IndexByte(value, 0) >= 0 {
		return fmt.Errorf("%w: %s contains NUL", ErrInvalidRequest, kind)
	}
	return nil
}

func validateTenant(v TenantID) error {
	return validateID("tenant_id", string(v), maxTenantLen)
}

func validatePrincipal(v PrincipalID) error {
	return validateID("principal_id", string(v), maxPrincipalLen)
}

func validateSession(v SessionID) error {
	return validateID("session_id", string(v), maxSessionLen)
}

func validateDomain(v DomainID) error {
	return validateID("domain", string(v), maxDomainLen)
}

// RouteInput is metadata trusted by the edge, plus the signed identity token.
// TenantID comes from the listener/SNI mapping rather than the request body.
type RouteInput struct {
	Token           string
	TenantID        TenantID
	PresentedDomain DomainID
}

type RouteResult struct {
	TenantID       TenantID
	PrincipalID    PrincipalID
	SessionID      SessionID
	AuthDomain     DomainID
	Epoch          uint64
	SessionCreated bool
}

// MigrationPlan is an immutable snapshot safe to return across package
// boundaries. Times are UTC.
type MigrationPlan struct {
	TenantID    TenantID  `json:"tenant_id"`
	Source      DomainID  `json:"source_domain"`
	Target      DomainID  `json:"target_domain"`
	Phase       Phase     `json:"phase"`
	Epoch       uint64    `json:"epoch"`
	StartedAt   time.Time `json:"started_at"`
	CommittedAt time.Time `json:"committed_at,omitempty"`
	DrainedAt   time.Time `json:"drained_at,omitempty"`
	AbortedAt   time.Time `json:"aborted_at,omitempty"`
}

type MigrationResult struct {
	TenantID TenantID      `json:"tenant_id"`
	Rehomed  uint64        `json:"rehomed"`
	Already  uint64        `json:"already_on_target"`
	Expired  uint64        `json:"expired"`
	Workers  int           `json:"workers"`
	Duration time.Duration `json:"duration"`
}

type CommitResult struct {
	Plan      MigrationPlan `json:"plan"`
	Duration  time.Duration `json:"duration"`
	WithinSLA bool          `json:"within_sla"`
}

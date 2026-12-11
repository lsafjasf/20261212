package gate

import "time"

type Phase string

const (
	PhaseIdle       Phase = "idle"
	PhaseAccepting  Phase = "accepting"
	PhaseReady      Phase = "ready"
	PhasePromoted   Phase = "promoted"
	PhaseRolledBack Phase = "rolled_back"
	PhaseFailed     Phase = "failed"
)

type Status struct {
	Phase              Phase     `json:"phase"`
	ActiveVersion      string    `json:"active_version"`
	ActiveRevision     string    `json:"active_revision"`
	ActiveGeneration   uint64    `json:"active_generation"`
	CandidateVersion   string    `json:"candidate_version,omitempty"`
	AcceptanceID       uint64    `json:"acceptance_id,omitempty"`
	StartedAt          time.Time `json:"started_at,omitempty"`
	ElapsedMS          float64   `json:"elapsed_ms"`
	Samples            uint64    `json:"samples"`
	BusinessErrors     uint64    `json:"business_errors"`
	Panics             uint64    `json:"panics"`
	Mismatches         uint64    `json:"mismatches"`
	DroppedSamples     uint64    `json:"dropped_samples"`
	ErrorRate          float64   `json:"error_rate"`
	MismatchRate       float64   `json:"mismatch_rate"`
	BaselineP99MS      float64   `json:"baseline_p99_ms"`
	StableP99MS        float64   `json:"stable_p99_ms"`
	ProductionP99MS    float64   `json:"production_p99_ms"`
	CandidateP99MS     float64   `json:"candidate_p99_ms"`
	ProductionP99Up    float64   `json:"production_p99_uplift"`
	CandidateP99Up     float64   `json:"candidate_p99_uplift"`
	CPUOverhead        float64   `json:"cpu_overhead"`
	CPUMeasured        bool      `json:"cpu_measured"`
	SamplingFraction   float64   `json:"sampling_fraction"`
	CanPromote         bool      `json:"can_promote"`
	Reasons            []string  `json:"reasons,omitempty"`
	LastRollbackMS     float64   `json:"last_rollback_ms"`
	RollbackDeadlineMS float64   `json:"rollback_deadline_ms"`
	RollbackWithinSLA  bool      `json:"rollback_within_sla"`
}

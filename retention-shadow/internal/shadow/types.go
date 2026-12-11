package shadow

import (
	"retention-shadow/internal/planfile"
	"retention-shadow/internal/resource"
	"retention-shadow/internal/retention"
)

// Mode selects which pipeline stages run.
type Mode string

const (
	ModeShadow Mode = "shadow"
	ModeVerify Mode = "verify"
	ModeApply  Mode = "apply"
	ModeAll    Mode = "all"
)

// Reasons counts decisions by their authoritative reason.
type Reasons struct {
	LegalHold       int64 `json:"legal_hold"`
	ProtectedTenant int64 `json:"protected_tenant"`
	TTLExpired      int64 `json:"ttl_expired"`
	WithinRetention int64 `json:"within_retention"`
}

// Report is the deterministic, comparable output of one stage.
type Report struct {
	Mode              Mode             `json:"mode"`
	Window            retention.Window `json:"window"`
	PolicyVersion     string           `json:"policy_version"`
	PolicyHash        string           `json:"policy_hash"`
	MessageCount      int64            `json:"message_count"`
	DeleteCount       int64            `json:"delete_count"`
	KeepCount         int64            `json:"keep_count"`
	SourceDigest      string           `json:"source_digest"`
	DecisionDigest    string           `json:"decision_digest"`
	PlanDigest        string           `json:"plan_digest"`
	PlanPath          string           `json:"plan_path"`
	PlanBytes         int64            `json:"plan_bytes"`
	Reasons           Reasons          `json:"reasons"`
	ElapsedMS         int64            `json:"elapsed_ms"`
	MessagesPerSecond float64          `json:"messages_per_second"`
}

// StageResult pairs a report with the resources it consumed.
type StageResult struct {
	Report    Report            `json:"report"`
	Resources resource.Snapshot `json:"resources"`
}

// DeleteSink is the only component allowed to remove messages. In
// production it wraps the online delete endpoint; the simulation records
// calls without touching the online stream.
type DeleteSink interface {
	// Delete removes one message. It must never be called before the full
	// verify stage has completed successfully.
	Delete(sequence int64) error
	// Calls returns how many delete requests were issued.
	Calls() int64
}

// RecordingSink counts delete calls in memory and never reaches the network.
type RecordingSink struct {
	calls int64
}

func (s *RecordingSink) Delete(int64) error {
	s.calls++
	return nil
}

func (s *RecordingSink) Calls() int64 { return s.calls }

// Config carries the fixed inputs of a pipeline run.
type Config struct {
	Window   retention.Window
	Policy   *retention.Policy
	PlanDir  string
	PlanName string
	Mode     Mode
	// Tamper hooks let tests inject drift; production leaves them nil.
	TamperSource bool
}

func planHeader(cfg Config, policyHash [32]byte) planfile.Header {
	return planfile.Header{
		Count:             cfg.Window.Count(),
		WindowStart:       cfg.Window.StartSequence,
		WindowEnd:         cfg.Window.EndSequence,
		WatermarkUnixNano: cfg.Window.WatermarkUnixNano,
		PolicyHash:        policyHash,
	}
}

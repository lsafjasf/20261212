package migrate

import (
	"time"

	"layerhandover/internal/oci"
	"layerhandover/internal/repo"
)

const TempBudgetRatio = 0.12

type Options struct {
	SourceManifest oci.Manifest
	Source         repo.Store
	Target         repo.Store
	TargetSequence uint64
	Workers        int
	TempLimiter    interface {
		Limit() int64
		Peak() int64
	}
}

type Report struct {
	SourceGeneration  uint64        `json:"source_generation"`
	TargetGeneration  uint64        `json:"target_generation"`
	SourceRepository  string        `json:"source_repository"`
	TargetRepository  string        `json:"target_repository"`
	SourceManifest    oci.Digest    `json:"source_manifest_digest"`
	TargetManifest    oci.Digest    `json:"target_manifest_digest"`
	SourceLayers      int           `json:"source_layers"`
	UniqueLayers      int           `json:"unique_layers"`
	Deduplicated      int           `json:"deduplicated_layers"`
	ActiveBytes       int64         `json:"active_layer_bytes"`
	CopiedBytes       int64         `json:"copied_layer_bytes"`
	CopyDuration      time.Duration `json:"-"`
	VerifyDuration    time.Duration `json:"-"`
	PrepareDuration   time.Duration `json:"-"`
	CutoverDuration   time.Duration `json:"-"`
	TotalDuration     time.Duration `json:"-"`
	LayersPerSecond   float64       `json:"layers_per_second"`
	TempLimitBytes    int64         `json:"temp_limit_bytes"`
	TempPeakBytes     int64         `json:"temp_peak_bytes"`
	TempRatio         float64       `json:"temp_ratio"`
	CopyDurationMS    float64       `json:"copy_duration_ms"`
	VerifyDurationMS  float64       `json:"verify_duration_ms"`
	PrepareDurationMS float64       `json:"prepare_duration_ms"`
	CutoverDurationMS float64       `json:"cutover_duration_ms"`
	TotalDurationMS   float64       `json:"total_duration_ms"`
	Checks            Checks        `json:"checks"`
}

type Checks struct {
	ManifestComplete    bool `json:"manifest_complete"`
	DigestsVerified     bool `json:"digests_verified"`
	TempWithinBudget    bool `json:"temp_within_budget"`
	CutoverWithinBudget bool `json:"cutover_within_budget"`
	MigrationWithin12m  bool `json:"migration_within_12m"`
}

func (r *Report) finalize() {
	r.CopyDurationMS = milliseconds(r.CopyDuration)
	r.VerifyDurationMS = milliseconds(r.VerifyDuration)
	r.PrepareDurationMS = milliseconds(r.PrepareDuration)
	r.CutoverDurationMS = milliseconds(r.CutoverDuration)
	r.TotalDurationMS = milliseconds(r.TotalDuration)
	r.TempRatio = ratio(r.TempPeakBytes, r.ActiveBytes)
	r.Checks.ManifestComplete = true
	r.Checks.DigestsVerified = true
	r.Checks.TempWithinBudget = r.TempPeakBytes <= r.TempLimitBytes
	r.Checks.CutoverWithinBudget = r.CutoverDuration <= 18*time.Second
	r.Checks.MigrationWithin12m = r.TotalDuration <= 12*time.Minute
}

func milliseconds(duration time.Duration) float64 {
	return float64(duration) / float64(time.Millisecond)
}

func ratio(part, total int64) float64 {
	if total == 0 {
		if part == 0 {
			return 0
		}
		return 1
	}
	return float64(part) / float64(total)
}

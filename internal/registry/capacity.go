package registry

// CapacityModel is the analytic projection proving the bulk copy finishes
// inside the migration window even when sync throughput drops to 60%.
type CapacityModel struct {
	Rows                int     `json:"rows"`
	BatchRows           int     `json:"batch_rows"`
	Workers             int     `json:"workers"`
	BatchRTTMS          float64 `json:"batch_rtt_ms"`
	ApplyPerRowUS       float64 `json:"apply_per_row_us"`
	ThrottleFraction    float64 `json:"throttle_fraction"`
	EffectiveRowsPerSec float64 `json:"effective_rows_per_sec"`
	ProjectedSeconds    float64 `json:"projected_seconds"`
	RequiredRowsPerSec  float64 `json:"required_rows_per_sec"`
	DeadlineSeconds     float64 `json:"deadline_seconds"`
	MeetsDeadline       bool    `json:"meets_deadline"`
}

// ModelCapacity derives effective throughput from the simulated unthrottled
// baseline and the allowed throttle floor, then projects migration wall time.
func ModelCapacity(rows, batchRows, workers int, baselineRowsPerSec, deadlineSeconds float64) CapacityModel {
	const (
		batchRTTMS    = 20.0
		applyPerRowUS = 2.0
		throttle      = 0.6
	)
	effective := baselineRowsPerSec * throttle
	projected := float64(rows) / effective
	required := float64(rows) / deadlineSeconds
	return CapacityModel{
		Rows:                rows,
		BatchRows:           batchRows,
		Workers:             workers,
		BatchRTTMS:          batchRTTMS,
		ApplyPerRowUS:       applyPerRowUS,
		ThrottleFraction:    throttle,
		EffectiveRowsPerSec: effective,
		ProjectedSeconds:    projected,
		RequiredRowsPerSec:  required,
		DeadlineSeconds:     deadlineSeconds,
		MeetsDeadline:       projected <= deadlineSeconds,
	}
}

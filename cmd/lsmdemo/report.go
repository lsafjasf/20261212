package main

type report struct {
	Mode                  string  `json:"mode"`
	Writes                int     `json:"writes"`
	Persisted             uint64  `json:"persisted"`
	Duplicates            uint64  `json:"duplicates"`
	NotCommitted          uint64  `json:"not_committed"`
	PendingRecovery       uint64  `json:"pending_recovery"`
	FalseSuccess          uint64  `json:"false_success"`
	DuplicateApplications uint64  `json:"duplicate_applications"`
	TornWALRecords        uint64  `json:"torn_wal_records"`
	LogicalMemoryBytes    int64   `json:"logical_memory_bytes"`
	PeakMemoryBytes       int64   `json:"peak_memory_bytes"`
	GoHeapAllocBytes      uint64  `json:"go_heap_alloc_bytes"`
	WriteP99Nanos         int64   `json:"write_p99_nanos"`
	ConfirmP99Nanos       int64   `json:"confirm_p99_nanos"`
	RecoveryMS            float64 `json:"recovery_ms"`
	StateConsistent       bool    `json:"state_consistent"`
	ConfirmationsOK       bool    `json:"confirmations_within_8s"`
	FailedChecks          int     `json:"failed_checks"`
	Dir                   string  `json:"dir"`
}

func (r report) passed() bool {
	return r.FalseSuccess == 0 &&
		r.DuplicateApplications == 0 &&
		r.StateConsistent &&
		r.ConfirmationsOK &&
		r.RecoveryMS <= 8000 &&
		r.WriteP99Nanos <= 140_000_000 &&
		r.PeakMemoryBytes <= 384<<20 &&
		r.FailedChecks == 0
}

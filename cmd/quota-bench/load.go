package main

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"crossregionquota/internal/quota"
)

type WindowAuditReport struct {
	Switches         int           `json:"switches"`
	Duration         time.Duration `json:"duration"`
	DurationMS       float64       `json:"duration_ms"`
	Rotations        int64         `json:"rotations"`
	ExpectedAccepted int64         `json:"expected_accepted"`
	ActualAccepted   int64         `json:"actual_accepted"`
	AcceptedDrift    int64         `json:"accepted_drift"`
	ExpectedRejected int64         `json:"expected_rejected"`
	ActualRejected   int64         `json:"actual_rejected"`
	RejectedDrift    int64         `json:"rejected_drift"`
	ZeroDrift        bool          `json:"zero_drift"`
}

func runWindowAudit(switches int) (WindowAuditReport, error) {
	if switches <= 0 {
		return WindowAuditReport{}, fmt.Errorf("switches must be positive")
	}
	ledger := quota.NewLedger("window-switch-audit", 1_000_000_000)
	var expectedAccepted, expectedRejected int64
	start := time.Now()
	for id := int64(1); id <= int64(switches); id++ {
		if _, _, err := ledger.Rotate(quota.WindowID(id)); err != nil {
			return WindowAuditReport{}, err
		}
		if ledger.TryAdmitOwn() {
			expectedAccepted++
		}
		ledger.RecordRejected()
		expectedRejected++
	}
	duration := time.Since(start)

	actualAccepted := ledger.TotalAccepted()
	actualRejected := ledger.TotalRejected()
	return WindowAuditReport{
		Switches:         switches,
		Duration:         duration,
		DurationMS:       float64(duration.Microseconds()) / 1000,
		Rotations:        ledger.RotationCount(),
		ExpectedAccepted: expectedAccepted,
		ActualAccepted:   actualAccepted,
		AcceptedDrift:    actualAccepted - expectedAccepted,
		ExpectedRejected: expectedRejected,
		ActualRejected:   actualRejected,
		RejectedDrift:    actualRejected - expectedRejected,
		ZeroDrift:        actualAccepted == expectedAccepted && actualRejected == expectedRejected && ledger.RotationCount() == int64(switches),
	}, nil
}

type ThroughputReport struct {
	Workers           int     `json:"workers"`
	RequestsPerWorker int     `json:"requests_per_worker"`
	TotalRequests     int64   `json:"total_requests"`
	BaselineAccepted  int64   `json:"baseline_accepted"`
	BorrowAccepted    int64   `json:"borrow_accepted"`
	BaselineDuration  string  `json:"baseline_duration"`
	BorrowDuration    string  `json:"borrow_duration"`
	BaselineOpsPerSec float64 `json:"baseline_ops_per_sec"`
	BorrowOpsPerSec   float64 `json:"borrow_ops_per_sec"`
	ThroughputRatio   float64 `json:"throughput_ratio_borrow_vs_baseline"`
	ThroughputFloor   float64 `json:"throughput_floor"`
	ThroughputOK      bool    `json:"throughput_ok"`
}

func runLoad(m *quota.Manager, region quota.RegionID, workers, perWorker int) (time.Duration, int64) {
	var wg sync.WaitGroup
	var accepted atomic.Int64
	start := time.Now()
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var localAccepted int64
			for i := 0; i < perWorker; i++ {
				if m.Allow(region).OK {
					localAccepted++
				}
			}
			accepted.Add(localAccepted)
		}()
	}
	wg.Wait()
	return time.Since(start), accepted.Load()
}

func runThroughput(workers, perWorker int) (ThroughputReport, error) {
	if workers <= 0 || perWorker <= 0 {
		return ThroughputReport{}, fmt.Errorf("workers and per-worker requests must be positive")
	}
	total := int64(workers * perWorker)
	cfg := quota.DefaultConfig()

	baseline := quota.NewManager(cfg)
	baseline.RegisterRegion("baseline-local", total)
	baselineDuration, baselineAccepted := runLoad(baseline, "baseline-local", workers, perWorker)
	baselineOps := float64(total) / baselineDuration.Seconds()

	borrow := quota.NewManager(cfg)
	borrowerBase := total / 4
	loanAmount := total - borrowerBase
	borrow.RegisterRegion("peak-borrower", borrowerBase)
	borrow.RegisterRegion("idle-lender", loanAmount)
	grant, err := borrow.Borrow(quota.LoanRequest{
		Lender:   "idle-lender",
		Borrower: "peak-borrower",
		Window:   0,
		Amount:   loanAmount,
	})
	if err != nil {
		return ThroughputReport{}, err
	}

	borrowDuration, borrowAccepted := runLoad(borrow, "peak-borrower", workers, perWorker)
	borrowOps := float64(total) / borrowDuration.Seconds()
	if _, err := borrow.Return(grant.ID); err != nil {
		return ThroughputReport{}, err
	}

	ratio := 0.0
	if baselineOps > 0 {
		ratio = borrowOps / baselineOps
	}
	const floor = 0.75
	return ThroughputReport{
		Workers:           workers,
		RequestsPerWorker: perWorker,
		TotalRequests:     total,
		BaselineAccepted:  baselineAccepted,
		BorrowAccepted:    borrowAccepted,
		BaselineDuration:  baselineDuration.String(),
		BorrowDuration:    borrowDuration.String(),
		BaselineOpsPerSec: baselineOps,
		BorrowOpsPerSec:   borrowOps,
		ThroughputRatio:   ratio,
		ThroughputFloor:   floor,
		ThroughputOK:      ratio >= floor && baselineAccepted == total && borrowAccepted == total,
	}, nil
}

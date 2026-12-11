package main

import (
	"fmt"

	"crossregionquota/internal/quota"
)

type SafetyReport struct {
	Workers                     int   `json:"workers"`
	RequestsPerWorker           int   `json:"requests_per_worker"`
	ProbeRequests               int64 `json:"probe_requests"`
	BorrowerBaseQuota           int64 `json:"borrower_base_quota"`
	LoanAmount                  int64 `json:"loan_amount"`
	HardCapacity                int64 `json:"hard_capacity"`
	Accepted                    int64 `json:"accepted"`
	Rejected                    int64 `json:"rejected"`
	ExcessAdmissions            int64 `json:"excess_admissions"`
	SettledConsumed             int64 `json:"settled_consumed"`
	SettledUnused               int64 `json:"settled_unused"`
	NegativeBalancesAfterReturn int64 `json:"negative_balances_after_return"`
	InvariantViolations         int64 `json:"invariant_violations"`
	OK                          bool  `json:"ok"`
}

// runSafetyProbe sends far more requests than the borrower's local quota plus
// the hard-capped loan. Every request beyond the combined capacity must be
// rejected, and returning the fully consumed grant must leave no negative
// balance or accounting invariant violation.
func runSafetyProbe(workers, requestsPerWorker int) (SafetyReport, error) {
	if workers <= 0 || requestsPerWorker <= 0 {
		return SafetyReport{}, fmt.Errorf("safety probe concurrency must be positive")
	}
	const (
		lender       quota.RegionID = "safety-lender"
		borrower     quota.RegionID = "safety-borrower"
		borrowerBase int64          = 1_000
		loanAmount   int64          = 4_000
		lenderBase   int64          = 10_000
	)

	m := quota.NewManager(quota.DefaultConfig())
	m.RegisterRegion(lender, lenderBase)
	m.RegisterRegion(borrower, borrowerBase)
	grant, err := m.Borrow(quota.LoanRequest{
		Lender: lender, Borrower: borrower, Window: 0, Amount: loanAmount,
	})
	if err != nil {
		return SafetyReport{}, err
	}

	probeRequests := int64(workers * requestsPerWorker)
	_, accepted := runLoad(m, borrower, workers, requestsPerWorker)
	hardCapacity := borrowerBase + loanAmount
	excess := accepted - hardCapacity
	if excess < 0 {
		excess = 0
	}

	settled, err := m.Return(grant.ID)
	if err != nil {
		return SafetyReport{}, err
	}
	invariants := quota.VerifyInvariants(m)
	negative := invariants.NegativeRegionBalances + invariants.NegativeBrokerAccounts

	return SafetyReport{
		Workers:                     workers,
		RequestsPerWorker:           requestsPerWorker,
		ProbeRequests:               probeRequests,
		BorrowerBaseQuota:           borrowerBase,
		LoanAmount:                  loanAmount,
		HardCapacity:                hardCapacity,
		Accepted:                    accepted,
		Rejected:                    probeRequests - accepted,
		ExcessAdmissions:            excess,
		SettledConsumed:             settled.Consumed,
		SettledUnused:               settled.Unused,
		NegativeBalancesAfterReturn: negative,
		InvariantViolations:         invariants.Violations(),
		OK: accepted == hardCapacity && excess == 0 &&
			negative == 0 && invariants.Violations() == 0 &&
			settled.Consumed == loanAmount && settled.Unused == 0,
	}, nil
}

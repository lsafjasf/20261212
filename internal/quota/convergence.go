package quota

import (
	"context"
	"fmt"
	"time"
)

type ConvergenceReport struct {
	Loans              int           `json:"loans"`
	Window             WindowID      `json:"window"`
	ReconcileInterval  time.Duration `json:"reconcile_interval"`
	MessageLatency     time.Duration `json:"message_latency"`
	Duration           time.Duration `json:"duration"`
	DurationMS         float64       `json:"duration_ms"`
	MaxAccountSkew     int64         `json:"max_account_skew"`
	NegativeBalances   int64         `json:"negative_balances"`
	OversoldAdmissions int64         `json:"oversold_admissions"`
	UnsettledGrants    int           `json:"unsettled_grants"`
	Converged          bool          `json:"converged"`
}

// RunConvergence exercises temporary loans, borrower traffic, asynchronous
// return batching, simulated cross-region latency, and final reconciliation.
// The deadline is the product SLO: cross-region quota must converge within 12s.
func RunConvergence(ctx context.Context, cfg Config, loans int, trafficPerLoan int64) (ConvergenceReport, error) {
	if loans <= 0 {
		loans = 1
	}
	if trafficPerLoan < 0 {
		trafficPerLoan = 0
	}
	cfg = cfg.withDefaults()
	window := WindowID(1)
	m := NewManager(cfg)

	lender := RegionID("region-lender")
	m.RegisterRegion(lender, 10_000_000)
	borrowers := make([]RegionID, loans)
	for i := 0; i < loans; i++ {
		borrowers[i] = RegionID(fmt.Sprintf("region-borrower-%02d", i))
		m.RegisterRegion(borrowers[i], 10_000)
	}
	if err := m.RotateWindows(window); err != nil {
		return ConvergenceReport{}, err
	}

	grants := make([]Grant, 0, loans)
	for i, borrower := range borrowers {
		amount := int64(100_000 + i*10_000)
		grant, err := m.Borrow(LoanRequest{
			Lender:   lender,
			Borrower: borrower,
			Window:   window,
			Amount:   amount,
		})
		if err != nil {
			return ConvergenceReport{}, err
		}
		grants = append(grants, grant)

		for request := int64(0); request < trafficPerLoan; request++ {
			decision := m.Allow(borrower)
			if !decision.OK {
				break
			}
		}
	}

	queue := make(chan GrantID, loans)
	settled := make(chan Grant, loans)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	go func() {
		ticker := time.NewTicker(cfg.ReconcileInterval)
		defer ticker.Stop()
		var batch []GrantID
		processBatch := func() {
			for _, id := range batch {
				if cfg.MessageLatency > 0 {
					select {
					case <-time.After(cfg.MessageLatency):
					case <-runCtx.Done():
						return
					}
				}
				grant, err := m.Return(id)
				if err == nil {
					select {
					case settled <- grant:
					case <-runCtx.Done():
						return
					}
				}
			}
			batch = nil
		}
		for {
			select {
			case id := <-queue:
				batch = append(batch, id)
			case <-ticker.C:
				processBatch()
			case <-runCtx.Done():
				return
			}
		}
	}()

	start := time.Now()
	for _, grant := range grants {
		queue <- grant.ID
	}

	settledGrants := make(map[GrantID]Grant, len(grants))
	deadline := time.NewTimer(cfg.ConvergenceDeadline)
	defer deadline.Stop()
	for len(settledGrants) < len(grants) {
		select {
		case grant := <-settled:
			settledGrants[grant.ID] = grant
		case <-deadline.C:
			report := buildConvergenceReport(cfg, loans, window, start, m, grants, settledGrants)
			return report, ErrConvergenceTimeout
		case <-ctx.Done():
			return buildConvergenceReport(cfg, loans, window, start, m, grants, settledGrants), ctx.Err()
		}
	}
	duration := time.Since(start)
	cancel()

	report := buildConvergenceReport(cfg, loans, window, start, m, grants, settledGrants)
	report.Duration = duration
	report.DurationMS = float64(duration.Microseconds()) / 1000.0
	report.Converged = report.UnsettledGrants == 0 &&
		report.NegativeBalances == 0 &&
		report.OversoldAdmissions == 0 &&
		report.MaxAccountSkew == 0
	return report, nil
}

func buildConvergenceReport(cfg Config, loans int, window WindowID, start time.Time, m *Manager, grants []Grant, settled map[GrantID]Grant) ConvergenceReport {
	report := ConvergenceReport{
		Loans:             loans,
		Window:            window,
		ReconcileInterval: cfg.ReconcileInterval,
		MessageLatency:    cfg.MessageLatency,
		Duration:          time.Since(start),
		DurationMS:        float64(time.Since(start).Microseconds()) / 1000.0,
	}
	snapshot := m.Broker().Snapshot()
	borrowerGrants := make(map[RegionID]int64)

	for _, grant := range grants {
		latest, ok := m.Broker().GetGrant(grant.ID)
		if !ok || latest.Status != GrantReturned {
			report.UnsettledGrants++
			continue
		}
		if !latest.Balanced() {
			report.NegativeBalances++
		}
		borrowerGrants[grant.Borrower] += grant.Amount

		lenderLedger, _ := m.Ledger(grant.Lender)
		lenderSnapshot := lenderLedger.Snapshot()
		account := snapshot.Accounts[grant.Lender]
		report.MaxAccountSkew = maxInt64(report.MaxAccountSkew, absInt64(account.LentPrincipal-lenderSnapshot.LentReserved))
		report.MaxAccountSkew = maxInt64(report.MaxAccountSkew, absInt64(account.BorrowConsumed-lenderSnapshot.ExternalUsed))
		if lenderSnapshot.Free < 0 || account.Free() < 0 ||
			lenderSnapshot.OwnUsed+lenderSnapshot.ExternalUsed+lenderSnapshot.LentReserved > lenderSnapshot.Base {
			report.NegativeBalances++
		}

		borrowerLedger, _ := m.Ledger(grant.Borrower)
		borrowerSnapshot := borrowerLedger.Snapshot()
		if borrowerSnapshot.Base-borrowerSnapshot.OwnUsed < 0 {
			report.NegativeBalances++
		}
		if pool, ok := m.Pool(grant.Borrower); ok && pool.Len() != 0 {
			report.MaxAccountSkew++
		}
	}

	for borrower, granted := range borrowerGrants {
		ledger, ok := m.Ledger(borrower)
		if !ok {
			continue
		}
		snap := ledger.Snapshot()
		if snap.Accepted > snap.Base+granted {
			report.OversoldAdmissions += snap.Accepted - snap.Base - granted
		}
	}
	return report
}

func absInt64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

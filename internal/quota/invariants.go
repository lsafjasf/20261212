package quota

// InvariantReport summarizes all hard accounting invariants across a manager.
type InvariantReport struct {
	NegativeRegionBalances int64 `json:"negative_region_balances"`
	RegionQuotaOversells   int64 `json:"region_quota_oversells"`
	UnbalancedLeases       int64 `json:"unbalanced_leases"`
	NegativeBrokerAccounts int64 `json:"negative_broker_accounts"`
	BrokerAccountOversells int64 `json:"broker_account_oversells"`
	UnbalancedGrants       int64 `json:"unbalanced_grants"`
}

func (r InvariantReport) Violations() int64 {
	return r.NegativeRegionBalances + r.RegionQuotaOversells + r.UnbalancedLeases +
		r.NegativeBrokerAccounts + r.BrokerAccountOversells + r.UnbalancedGrants
}

// VerifyInvariants checks every region window, active lease, broker account,
// and grant against the non-negative and no-oversell identities.
func VerifyInvariants(m *Manager) InvariantReport {
	var report InvariantReport

	for _, regionID := range m.regions() {
		ledger, ok := m.Ledger(regionID)
		if !ok {
			report.NegativeRegionBalances++
			continue
		}
		snapshot := ledger.Snapshot()
		if !snapshot.NonNegative() {
			report.NegativeRegionBalances++
		}
		if snapshot.OwnUsed+snapshot.ExternalUsed+snapshot.LentReserved > snapshot.Base {
			report.RegionQuotaOversells++
		}
		pool, ok := m.Pool(regionID)
		if !ok {
			report.UnbalancedLeases++
			continue
		}
		for _, lease := range pool.ActiveLeases() {
			consumed, unused := lease.Settlement()
			if consumed < 0 || unused < 0 || consumed+unused != lease.Amount {
				report.UnbalancedLeases++
			}
		}
	}

	snapshot := m.Broker().Snapshot()
	for _, account := range snapshot.Accounts {
		if account.Quota < 0 || account.LentPrincipal < 0 || account.BorrowConsumed < 0 ||
			account.ReturnedUnused < 0 || account.Free() < 0 {
			report.NegativeBrokerAccounts++
		}
		if account.LentPrincipal+account.BorrowConsumed > account.Quota {
			report.BrokerAccountOversells++
		}
	}
	for _, grant := range snapshot.Grants {
		if !grant.Balanced() {
			report.UnbalancedGrants++
		}
	}
	return report
}

package retention

// Policy is the retention rule set evaluated against every message. Its
// canonical encoding (see policy.go Canonical) is hashed so any drift
// between shadow, verify and apply is detected before deletion.
type Policy struct {
	Version          string
	TTLSeconds       int64
	ProtectedTenants map[uint32]struct{}
}

// NewPolicy builds the simulated retention policy. Tenant protection is
// derived deterministically rather than stored as a large set.
func NewPolicy(version string, ttlSeconds int64) *Policy {
	return &Policy{
		Version:          version,
		TTLSeconds:       ttlSeconds,
		ProtectedTenants: map[uint32]struct{}{},
	}
}

// IsProtectedTenant reports whether the tenant is exempt from deletion.
// The predicate is fixed and deterministic across every run mode.
func (p *Policy) IsProtectedTenant(tenantID uint32) bool {
	return tenantID%1000 < 16
}

// Evaluate applies the policy to one message at the window watermark. The
// precedence is fixed: legal hold, then protected tenant, then TTL. The same
// function is used by shadow, verify and apply, guaranteeing identical
// decisions for identical inputs.
func (p *Policy) Evaluate(m Message, watermarkUnixNano int64) Decision {
	d := Decision{Sequence: m.Sequence}
	switch {
	case m.LegalHold:
		d.Reason = ReasonLegalHold
	case p.IsProtectedTenant(m.TenantID):
		d.Reason = ReasonProtectedTenant
	case watermarkUnixNano-m.TimestampUnixNano > p.TTLSeconds*1_000_000_000:
		d.Reason = ReasonTTLExpired
	default:
		d.Reason = ReasonWithinRetention
	}
	return d
}

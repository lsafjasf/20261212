package routing

import (
	"fmt"
	"io"
	"sync/atomic"
	"time"
)

var routeLatencyBuckets = [...]float64{
	0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.02, 0.05, 0.1, 0.25, 1,
}

type Metrics struct {
	routes              atomic.Uint64
	rejected            atomic.Uint64
	invalidTokens       atomic.Uint64
	tenantMismatches    atomic.Uint64
	identityMismatches  atomic.Uint64
	domainHops          atomic.Uint64
	sessionsCreated     atomic.Uint64
	sessionsRehomed     atomic.Uint64
	migrationCommits    atomic.Uint64
	routeLatencyBuckets [len(routeLatencyBuckets)]atomic.Uint64
	routeLatencyCount   atomic.Uint64
	routeLatencyNanos   atomic.Uint64
}

func (m *Metrics) ObserveRoute(start time.Time) {
	elapsed := time.Since(start)
	m.routes.Add(1)
	m.routeLatencyCount.Add(1)
	m.routeLatencyNanos.Add(uint64(elapsed))
	seconds := elapsed.Seconds()
	for i, upper := range routeLatencyBuckets {
		if seconds <= upper {
			m.routeLatencyBuckets[i].Add(1)
		}
	}
}

func (m *Metrics) IncRejected()               { m.rejected.Add(1) }
func (m *Metrics) IncInvalidToken()           { m.invalidTokens.Add(1) }
func (m *Metrics) IncTenantMismatch()         { m.tenantMismatches.Add(1) }
func (m *Metrics) IncIdentityMismatch()       { m.identityMismatches.Add(1) }
func (m *Metrics) IncDomainHop()              { m.domainHops.Add(1) }
func (m *Metrics) IncSessionCreated()         { m.sessionsCreated.Add(1) }
func (m *Metrics) IncSessionRehomed(n uint64) { m.sessionsRehomed.Add(n) }
func (m *Metrics) IncMigrationCommit()        { m.migrationCommits.Add(1) }

func (m *Metrics) RouteCount() uint64            { return m.routes.Load() }
func (m *Metrics) IdentityMismatchCount() uint64 { return m.identityMismatches.Load() }
func (m *Metrics) DomainHopCount() uint64        { return m.domainHops.Load() }
func (m *Metrics) RehomedCount() uint64          { return m.sessionsRehomed.Load() }
func (m *Metrics) MigrationCommitCount() uint64  { return m.migrationCommits.Load() }

// RouteLatencyP99 returns a conservative bucket upper bound. It is intended
// for the local SLO check, not for billing-grade observability.
func (m *Metrics) RouteLatencyP99() time.Duration {
	count := m.routeLatencyCount.Load()
	if count == 0 {
		return 0
	}
	target := (count*99 + 99) / 100
	for i := range routeLatencyBuckets {
		if m.routeLatencyBuckets[i].Load() >= target {
			return time.Duration(routeLatencyBuckets[i] * float64(time.Second))
		}
	}
	return time.Second
}

func (m *Metrics) WriteTo(w io.Writer) (int64, error) {
	count := m.routeLatencyCount.Load()
	sum := m.routeLatencyNanos.Load()
	lines := []struct {
		name  string
		value uint64
	}{
		{"authroute_routes_total", m.routes.Load()},
		{"authroute_route_rejections_total", m.rejected.Load()},
		{"authroute_invalid_tokens_total", m.invalidTokens.Load()},
		{"authroute_tenant_mismatches_total", m.tenantMismatches.Load()},
		{"authroute_identity_mismatches_total", m.identityMismatches.Load()},
		{"authroute_session_domain_hops_total", m.domainHops.Load()},
		{"authroute_sessions_created_total", m.sessionsCreated.Load()},
		{"authroute_sessions_rehomed_total", m.sessionsRehomed.Load()},
		{"authroute_migration_commits_total", m.migrationCommits.Load()},
	}
	var written int64
	for _, line := range lines {
		n, err := fmt.Fprintf(w, "# TYPE %s counter\n%s %d\n", line.name, line.name, line.value)
		written += int64(n)
		if err != nil {
			return written, err
		}
	}
	n, err := fmt.Fprintf(w, "# TYPE authroute_route_latency_seconds histogram\n")
	written += int64(n)
	if err != nil {
		return written, err
	}
	for i, upper := range routeLatencyBuckets {
		n, err := fmt.Fprintf(w, "authroute_route_latency_seconds_bucket{le=\"%g\"} %d\n",
			upper, m.routeLatencyBuckets[i].Load())
		written += int64(n)
		if err != nil {
			return written, err
		}
	}
	n, err = fmt.Fprintf(w,
		"authroute_route_latency_seconds_bucket{le=\"+Inf\"} %d\n"+
			"authroute_route_latency_seconds_sum %0.9f\n"+
			"authroute_route_latency_seconds_count %d\n",
		count, float64(sum)/float64(time.Second), count)
	written += int64(n)
	return written, err
}

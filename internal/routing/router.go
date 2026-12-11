package routing

import (
	"context"
	"fmt"
	"sync"
	"time"
)

const (
	DefaultSessionTTL       = 30 * time.Minute
	DefaultShardCount       = 256
	DefaultMigrationWorkers = 64
	DefaultSweepInterval    = 5 * time.Minute
	MinSweepInterval        = time.Second
	SwitchSLABudget         = 15 * time.Second
)

type RouterConfig struct {
	SigningKey       []byte
	DefaultDomain    DomainID
	SessionTTL       time.Duration
	ShardCount       int
	MigrationWorkers int
	SweepInterval    time.Duration
}

type Router struct {
	tokens           *TokenCodec
	registry         *SessionRegistry
	plans            *PlanManager
	metrics          *Metrics
	migrationWorkers int
	stopSweep        chan struct{}
	sweepDone        chan struct{}
	closeOnce        sync.Once
}

func NewRouter(cfg RouterConfig) (*Router, error) {
	tokens, err := NewTokenCodec(cfg.SigningKey)
	if err != nil {
		return nil, err
	}
	if cfg.DefaultDomain == "" {
		return nil, fmt.Errorf("%w: default domain is required", ErrInvalidRequest)
	}
	plans, err := NewPlanManager(cfg.DefaultDomain)
	if err != nil {
		return nil, err
	}
	if cfg.SessionTTL == 0 {
		cfg.SessionTTL = DefaultSessionTTL
	}
	if cfg.SessionTTL < 0 {
		return nil, fmt.Errorf("%w: session TTL must be positive", ErrInvalidRequest)
	}
	if cfg.ShardCount == 0 {
		cfg.ShardCount = DefaultShardCount
	}
	if cfg.ShardCount < 1 || cfg.ShardCount&(cfg.ShardCount-1) != 0 {
		return nil, fmt.Errorf("%w: shard count must be a power of two", ErrInvalidRequest)
	}
	if cfg.MigrationWorkers <= 0 {
		cfg.MigrationWorkers = DefaultMigrationWorkers
	}
	if cfg.SweepInterval <= 0 {
		cfg.SweepInterval = cfg.SessionTTL / 4
		if cfg.SweepInterval < MinSweepInterval {
			cfg.SweepInterval = MinSweepInterval
		}
		if cfg.SweepInterval > DefaultSweepInterval {
			cfg.SweepInterval = DefaultSweepInterval
		}
	}
	router := &Router{
		tokens:           tokens,
		registry:         NewSessionRegistry(cfg.ShardCount, cfg.SessionTTL),
		plans:            plans,
		metrics:          &Metrics{},
		migrationWorkers: cfg.MigrationWorkers,
		stopSweep:        make(chan struct{}),
		sweepDone:        make(chan struct{}),
	}
	go router.sweepLoop(cfg.SweepInterval)
	return router, nil
}

func (r *Router) Close() {
	r.closeOnce.Do(func() {
		close(r.stopSweep)
		<-r.sweepDone
	})
}

func (r *Router) sweepLoop(interval time.Duration) {
	defer close(r.sweepDone)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			r.registry.SweepExpired()
		case <-r.stopSweep:
			return
		}
	}
}

func (r *Router) Route(input RouteInput) (result RouteResult, err error) {
	start := time.Now()
	defer func() {
		r.metrics.ObserveRoute(start)
		if err != nil {
			r.metrics.IncRejected()
		}
	}()

	if err = validateTenant(input.TenantID); err != nil {
		return RouteResult{}, err
	}
	claims, err := r.tokens.Verify(input.Token)
	if err != nil {
		if err == ErrInvalidToken {
			r.metrics.IncInvalidToken()
		}
		return RouteResult{}, err
	}
	if claims.TenantID != input.TenantID {
		r.metrics.IncTenantMismatch()
		return RouteResult{}, ErrTenantMismatch
	}

	var presentedCode uint32
	if input.PresentedDomain != "" {
		if err = validateDomain(input.PresentedDomain); err != nil {
			return RouteResult{}, err
		}
		var ok bool
		presentedCode, ok = r.plans.DomainCode(input.PresentedDomain)
		if !ok {
			return RouteResult{}, ErrUnknownDomain
		}
	}

	key := makeSessionKey(claims.TenantID, claims.SessionID)
	tenantTag := tenantIdentityTag(claims.TenantID)
	principalTag := principalIdentityTag(claims.PrincipalID)
	binding, found, expired := r.registry.Get(key)
	if expired {
		r.registry.DeleteExpired(key)
		return RouteResult{}, ErrSessionExpired
	}
	if found {
		return r.bindingResult(claims, binding, presentedCode, false)
	}

	created := false
	err = r.plans.Admit(input.TenantID, func(domainCode uint32, epoch uint64) error {
		existing, ok, wasExpired := r.registry.Get(key)
		if wasExpired {
			r.registry.DeleteExpired(key)
			return ErrSessionExpired
		}
		if ok {
			if existing.tenantTag != tenantTag || existing.principalTag != principalTag {
				r.metrics.IncIdentityMismatch()
				return ErrIdentityMismatch
			}
			binding = existing
			return nil
		}
		if presentedCode != 0 && presentedCode != domainCode {
			r.metrics.IncDomainHop()
			return ErrSessionDomainHop
		}
		bound, wasCreated, bindErr := r.registry.BindIfAbsent(
			key, tenantTag, principalTag, domainCode, epoch)
		if bindErr != nil {
			if bindErr == ErrIdentityMismatch {
				r.metrics.IncIdentityMismatch()
			}
			return bindErr
		}
		binding = bound
		created = wasCreated
		if !created && presentedCode != 0 && presentedCode != binding.domain {
			r.metrics.IncDomainHop()
			return ErrSessionDomainHop
		}
		return nil
	})
	if err != nil {
		return RouteResult{}, err
	}
	if created {
		r.metrics.IncSessionCreated()
	}
	return r.bindingResult(claims, binding, presentedCode, created)
}

func (r *Router) bindingResult(
	claims TokenClaims,
	binding sessionBinding,
	presentedCode uint32,
	created bool,
) (RouteResult, error) {
	if binding.tenantTag != tenantIdentityTag(claims.TenantID) ||
		binding.principalTag != principalIdentityTag(claims.PrincipalID) {
		r.metrics.IncIdentityMismatch()
		return RouteResult{}, ErrIdentityMismatch
	}
	if presentedCode != 0 && presentedCode != binding.domain {
		r.metrics.IncDomainHop()
		return RouteResult{}, ErrSessionDomainHop
	}
	domain, ok := r.plans.DomainName(binding.domain)
	if !ok {
		return RouteResult{}, ErrUnknownDomain
	}
	return RouteResult{
		TenantID:       claims.TenantID,
		PrincipalID:    claims.PrincipalID,
		SessionID:      claims.SessionID,
		AuthDomain:     domain,
		Epoch:          binding.epoch,
		SessionCreated: created,
	}, nil
}

func (r *Router) BeginMigration(tenant TenantID, source, target DomainID) (MigrationPlan, error) {
	return r.plans.Begin(tenant, source, target)
}

func (r *Router) CommitMigration(tenant TenantID) (CommitResult, error) {
	start := time.Now()
	plan, err := r.plans.Commit(tenant)
	elapsed := time.Since(start)
	if err != nil {
		return CommitResult{}, err
	}
	r.metrics.IncMigrationCommit()
	return CommitResult{
		Plan:      plan,
		Duration:  elapsed,
		WithinSLA: elapsed <= SwitchSLABudget,
	}, nil
}

func (r *Router) AbortMigration(tenant TenantID) (MigrationPlan, error) {
	return r.plans.Abort(tenant)
}

func (r *Router) MigrateTenant(
	ctx context.Context,
	tenant TenantID,
	workers int,
) (MigrationResult, error) {
	if workers <= 0 {
		workers = r.migrationWorkers
	}
	source, target, epoch, err := r.plans.RehomeTarget(tenant)
	if err != nil {
		return MigrationResult{}, err
	}
	start := time.Now()
	stats, err := r.registry.RehomeTenant(
		ctx, tenantIdentityTag(tenant), source, target, epoch, workers)
	elapsed := time.Since(start)
	r.metrics.IncSessionRehomed(stats.Rehomed)
	if err != nil {
		return MigrationResult{}, err
	}
	return MigrationResult{
		TenantID: tenant,
		Rehomed:  stats.Rehomed,
		Already:  stats.Already,
		Expired:  stats.Expired,
		Workers:  workers,
		Duration: elapsed,
	}, nil
}

func (r *Router) CompleteMigration(tenant TenantID) (MigrationPlan, error) {
	source, _, _, err := r.plans.RehomeTarget(tenant)
	if err != nil {
		return MigrationPlan{}, err
	}
	if remaining := r.registry.CountDomain(tenantIdentityTag(tenant), source); remaining != 0 {
		return MigrationPlan{}, fmt.Errorf("%w: %d sessions remain", ErrSourceSessionsExist, remaining)
	}
	return r.plans.Drain(tenant)
}

func (r *Router) MigrationPlan(tenant TenantID) (MigrationPlan, bool) {
	return r.plans.Plan(tenant)
}

func (r *Router) Metrics() *Metrics {
	return r.metrics
}

func (r *Router) SessionCount() int {
	total := 0
	for i := range r.registry.shards {
		shard := &r.registry.shards[i]
		shard.mu.RLock()
		total += len(shard.entries)
		shard.mu.RUnlock()
	}
	return total
}

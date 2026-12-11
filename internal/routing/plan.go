package routing

import (
	"fmt"
	"sync"
	"time"
)

type Phase uint8

const (
	PhaseStaged Phase = iota + 1
	PhaseCutover
	PhaseDrained
	PhaseAborted
)

func (p Phase) String() string {
	switch p {
	case PhaseStaged:
		return "staged"
	case PhaseCutover:
		return "cutover"
	case PhaseDrained:
		return "drained"
	case PhaseAborted:
		return "aborted"
	default:
		return "unknown"
	}
}

func (p Phase) MarshalText() ([]byte, error) {
	return []byte(p.String()), nil
}

func (p *Phase) UnmarshalText(text []byte) error {
	switch string(text) {
	case "staged":
		*p = PhaseStaged
	case "cutover":
		*p = PhaseCutover
	case "drained":
		*p = PhaseDrained
	case "aborted":
		*p = PhaseAborted
	default:
		return fmt.Errorf("%w: unknown phase %q", ErrInvalidRequest, text)
	}
	return nil
}

type DomainDirectory struct {
	mu     sync.RWMutex
	byName map[DomainID]uint32
	byCode map[uint32]DomainID
	next   uint32
}

func NewDomainDirectory(domains ...DomainID) (*DomainDirectory, error) {
	directory := &DomainDirectory{
		byName: make(map[DomainID]uint32),
		byCode: make(map[uint32]DomainID),
		next:   1,
	}
	for _, domain := range domains {
		if _, err := directory.ensure(domain); err != nil {
			return nil, err
		}
	}
	return directory, nil
}

func (d *DomainDirectory) ensure(domain DomainID) (uint32, error) {
	if err := validateDomain(domain); err != nil {
		return 0, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if code, ok := d.byName[domain]; ok {
		return code, nil
	}
	code := d.next
	d.next++
	if code == 0 {
		return 0, fmt.Errorf("%w: domain code exhausted", ErrInvalidRequest)
	}
	d.byName[domain] = code
	d.byCode[code] = domain
	return code, nil
}

func (d *DomainDirectory) Code(domain DomainID) (uint32, bool) {
	d.mu.RLock()
	code, ok := d.byName[domain]
	d.mu.RUnlock()
	return code, ok
}

func (d *DomainDirectory) Name(code uint32) (DomainID, bool) {
	d.mu.RLock()
	domain, ok := d.byCode[code]
	d.mu.RUnlock()
	return domain, ok
}

type planState struct {
	plan       MigrationPlan
	sourceCode uint32
	targetCode uint32
}

type PlanManager struct {
	mu            sync.RWMutex
	plans         map[TenantID]*planState
	domains       *DomainDirectory
	defaultCode   uint32
	defaultDomain DomainID
	clock         func() time.Time
}

func NewPlanManager(defaultDomain DomainID) (*PlanManager, error) {
	domains, err := NewDomainDirectory(defaultDomain)
	if err != nil {
		return nil, err
	}
	code, _ := domains.Code(defaultDomain)
	return &PlanManager{
		plans:         make(map[TenantID]*planState),
		domains:       domains,
		defaultCode:   code,
		defaultDomain: defaultDomain,
		clock:         time.Now,
	}, nil
}

// Admit holds the plan read lock while the caller creates a new binding. A
// commit cannot interleave between choosing the domain and persisting it.
func (m *PlanManager) Admit(tenant TenantID, bind func(domainCode uint32, epoch uint64) error) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if state, ok := m.plans[tenant]; ok {
		switch state.plan.Phase {
		case PhaseStaged:
			return bind(state.sourceCode, state.plan.Epoch)
		case PhaseCutover, PhaseDrained:
			return bind(state.targetCode, state.plan.Epoch)
		case PhaseAborted:
			return bind(state.sourceCode, state.plan.Epoch)
		default:
			return ErrPlanPhase
		}
	}
	return bind(m.defaultCode, 0)
}

func (m *PlanManager) Begin(tenant TenantID, source, target DomainID) (MigrationPlan, error) {
	if err := validateTenant(tenant); err != nil {
		return MigrationPlan{}, err
	}
	if source == target {
		return MigrationPlan{}, fmt.Errorf("%w: source and target domains must differ", ErrInvalidRequest)
	}
	sourceCode, err := m.domains.ensure(source)
	if err != nil {
		return MigrationPlan{}, err
	}
	targetCode, err := m.domains.ensure(target)
	if err != nil {
		return MigrationPlan{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	nextEpoch := uint64(1)
	currentDomain := m.defaultDomain
	if previous, ok := m.plans[tenant]; ok {
		if previous.plan.Phase != PhaseDrained && previous.plan.Phase != PhaseAborted {
			return MigrationPlan{}, fmt.Errorf("%w: tenant already has an active migration", ErrPlanConflict)
		}
		nextEpoch = previous.plan.Epoch + 1
		if previous.plan.Phase == PhaseDrained {
			currentDomain = previous.plan.Target
		} else {
			currentDomain = previous.plan.Source
		}
	}
	if source != currentDomain {
		return MigrationPlan{}, fmt.Errorf("%w: source must be current domain %q",
			ErrInvalidRequest, currentDomain)
	}
	now := m.clock().UTC()
	state := &planState{
		plan: MigrationPlan{
			TenantID:  tenant,
			Source:    source,
			Target:    target,
			Phase:     PhaseStaged,
			Epoch:     nextEpoch,
			StartedAt: now,
		},
		sourceCode: sourceCode,
		targetCode: targetCode,
	}
	m.plans[tenant] = state
	return state.plan, nil
}

func (m *PlanManager) Commit(tenant TenantID) (MigrationPlan, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	state, ok := m.plans[tenant]
	if !ok {
		return MigrationPlan{}, ErrPlanNotFound
	}
	if state.plan.Phase != PhaseStaged {
		return MigrationPlan{}, fmt.Errorf("%w: expected staged, got %s", ErrPlanPhase, state.plan.Phase)
	}
	state.plan.Epoch++
	state.plan.Phase = PhaseCutover
	state.plan.CommittedAt = m.clock().UTC()
	return state.plan, nil
}

func (m *PlanManager) Drain(tenant TenantID) (MigrationPlan, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	state, ok := m.plans[tenant]
	if !ok {
		return MigrationPlan{}, ErrPlanNotFound
	}
	if state.plan.Phase != PhaseCutover {
		return MigrationPlan{}, fmt.Errorf("%w: expected cutover, got %s", ErrPlanPhase, state.plan.Phase)
	}
	state.plan.Phase = PhaseDrained
	state.plan.DrainedAt = m.clock().UTC()
	return state.plan, nil
}

func (m *PlanManager) Abort(tenant TenantID) (MigrationPlan, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	state, ok := m.plans[tenant]
	if !ok {
		return MigrationPlan{}, ErrPlanNotFound
	}
	if state.plan.Phase != PhaseStaged {
		return MigrationPlan{}, fmt.Errorf("%w: expected staged, got %s", ErrPlanPhase, state.plan.Phase)
	}
	state.plan.Phase = PhaseAborted
	state.plan.AbortedAt = m.clock().UTC()
	return state.plan, nil
}

func (m *PlanManager) Plan(tenant TenantID) (MigrationPlan, bool) {
	m.mu.RLock()
	state, ok := m.plans[tenant]
	if !ok {
		m.mu.RUnlock()
		return MigrationPlan{}, false
	}
	plan := state.plan
	m.mu.RUnlock()
	return plan, true
}

func (m *PlanManager) RehomeTarget(tenant TenantID) (uint32, uint32, uint64, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	state, ok := m.plans[tenant]
	if !ok {
		return 0, 0, 0, ErrPlanNotFound
	}
	if state.plan.Phase != PhaseCutover {
		return 0, 0, 0, fmt.Errorf("%w: expected cutover, got %s", ErrPlanPhase, state.plan.Phase)
	}
	return state.sourceCode, state.targetCode, state.plan.Epoch, nil
}

func (m *PlanManager) DomainCode(domain DomainID) (uint32, bool) {
	return m.domains.Code(domain)
}

func (m *PlanManager) DomainName(code uint32) (DomainID, bool) {
	return m.domains.Name(code)
}

func (m *PlanManager) DefaultDomain() DomainID {
	return m.defaultDomain
}

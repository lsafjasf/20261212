package audit

import (
	"errors"
	"path"
	"strings"
	"time"
)

// Level describes how loudly a matched request must be audited.
type Level int

const (
	LevelNone Level = iota
	LevelInfo
	LevelWarn
)

// Rule is one declarative audit rule. An empty Methods list matches every
// method; Sampling is in [0,1] with 1 meaning "record every request".
type Rule struct {
	ID       string   `json:"id"`
	Paths    []string `json:"paths"`
	Methods  []string `json:"methods"`
	Level    Level    `json:"level"`
	Sampling float64  `json:"sampling"`
}

// Policy is a versioned, user-supplied audit configuration. Version numbers
// must be monotonically increasing; a whole Policy becomes one immutable
// Snapshot once compiled.
type Policy struct {
	Version   int64     `json:"version"`
	Revision  string    `json:"revision"`
	UpdatedAt time.Time `json:"updated_at"`
	Rules     []Rule    `json:"rules"`
}

// Decision is the fully resolved audit outcome for one request. It only
// contains value types, so it stays valid after the request Scope ends and
// the backing Snapshot may have been retired.
type Decision struct {
	PolicyVersion int64
	RuleID        string
	Level         Level
	Record        bool
}

// Request is the request surface the engine needs to make a decision.
type Request struct {
	ID     string
	Method string
	Path   string
}

// compiledRule holds pre-resolved matchers so evaluation does no allocation
// and no parsing on the hot path.
type compiledRule struct {
	id       string
	globs    []string
	matchers []pathMatcher
	methods  map[string]struct{}
	level    Level
	sampling float64
	// samplingBase is sampling scaled to 10000 buckets, precomputed once.
	samplingBase uint32
}

// pathMatcher is a pre-parsed glob. Only the patterns the engine actually
// needs are supported: exact paths and a trailing "*" wildcard for one path
// segment or the remainder of the path. Everything else falls back to
// path.Match at compile time validation.
type pathMatcher struct {
	prefix   string
	wildcard bool
	exact    string
	generic  bool
}

func compileMatcher(glob string) (pathMatcher, error) {
	if !strings.ContainsAny(glob, "*?[") {
		return pathMatcher{exact: glob}, nil
	}
	if strings.HasSuffix(glob, "/*") &&
		!strings.ContainsAny(strings.TrimSuffix(glob, "/*"), "*?[") {
		return pathMatcher{prefix: strings.TrimSuffix(glob, "*"), wildcard: true}, nil
	}
	// Validate unsupported glob syntax eagerly; evaluation still uses the
	// generic matcher for these rare cases.
	if _, err := path.Match(glob, glob); err != nil {
		return pathMatcher{}, err
	}
	return pathMatcher{exact: glob, wildcard: false, generic: true}, nil
}

func (m pathMatcher) matches(p string) bool {
	switch {
	case m.generic:
		ok, _ := path.Match(m.exact, p)
		return ok
	case m.wildcard:
		return strings.HasPrefix(p, m.prefix)
	default:
		return m.exact == p
	}
}

// Snapshot is an immutable, compiled policy version. Snapshots are never
// mutated in place: a policy switch publishes a brand new Snapshot and
// retires the previous one once every in-flight request has released it.
type Snapshot struct {
	version   int64
	revision  string
	updatedAt time.Time
	rules     []compiledRule
}

var (
	ErrEmptyPolicy  = errors.New("audit: policy has no version or rules")
	ErrBadVersion   = errors.New("audit: policy version must be greater than current version")
	ErrBadSampling  = errors.New("audit: rule sampling must be within [0,1]")
	ErrNoPolicy     = errors.New("audit: no policy loaded (fail-closed)")
	ErrSnapshotGone = errors.New("audit: snapshot retired before request finished")
)

// Compile validates a Policy and turns it into an immutable Snapshot. All
// expensive work (validation, glob parsing) happens here, off the hot path.
func (p *Policy) Compile() (*Snapshot, error) {
	if p == nil || p.Version <= 0 || len(p.Rules) == 0 {
		return nil, ErrEmptyPolicy
	}
	snap := &Snapshot{
		version:   p.Version,
		revision:  p.Revision,
		updatedAt: p.UpdatedAt,
		rules:     make([]compiledRule, 0, len(p.Rules)),
	}
	for _, r := range p.Rules {
		if r.Sampling < 0 || r.Sampling > 1 {
			return nil, ErrBadSampling
		}
		cr := compiledRule{
			id:           r.ID,
			globs:        append([]string(nil), r.Paths...),
			level:        r.Level,
			sampling:     r.Sampling,
			samplingBase: uint32(r.Sampling * 10000),
		}
		for _, g := range r.Paths {
			m, err := compileMatcher(g)
			if err != nil {
				return nil, err
			}
			cr.matchers = append(cr.matchers, m)
		}
		if len(r.Methods) > 0 {
			cr.methods = make(map[string]struct{}, len(r.Methods))
			for _, m := range r.Methods {
				cr.methods[strings.ToUpper(m)] = struct{}{}
			}
		}
		snap.rules = append(snap.rules, cr)
	}
	return snap, nil
}

func (s *Snapshot) Version() int64 { return s.version }

// evaluate resolves the first matching rule. Matching is deterministic and
// allocation-free; sampling decisions hash the request ID so retries of the
// same request under the same version always reach the same decision.
func (s *Snapshot) evaluate(req Request) Decision {
	d := Decision{PolicyVersion: s.version}
	for i := range s.rules {
		r := &s.rules[i]
		if len(r.methods) > 0 {
			if _, ok := r.methods[req.Method]; !ok {
				continue
			}
		}
		matched := false
		for _, m := range r.matchers {
			if m.matches(req.Path) {
				matched = true
				break
			}
		}
		if !matched {
			continue
		}
		d.RuleID = r.id
		d.Level = r.level
		if r.samplingBase >= 10000 {
			d.Record = true
		} else if r.samplingBase > 0 {
			// Inline FNV-1a avoids an allocation on the hot path.
			h := uint32(2166136261)
			for i := 0; i < len(req.ID); i++ {
				h ^= uint32(req.ID[i])
				h *= 16777619
			}
			for i := 0; i < len(r.id); i++ {
				h ^= uint32(r.id[i])
				h *= 16777619
			}
			d.Record = h%10000 < r.samplingBase
		}
		return d
	}
	return d
}

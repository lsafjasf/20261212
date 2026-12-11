package gate

import (
	"fmt"
	"time"
)

// Limits are the acceptance thresholds. Rates are fractions, not percentages.
type Limits struct {
	MinSamples  uint64
	ErrorBudget float64
	P99Uplift   float64
	CPUBudget   float64
	MaxDuration time.Duration
}

func DefaultLimits() Limits {
	return Limits{
		MinSamples:  500,
		ErrorBudget: 0.0005,
		P99Uplift:   0.08,
		CPUBudget:   0.15,
		MaxDuration: 60 * time.Second,
	}
}

type Measurements struct {
	Samples           uint64
	CandidateFailures uint64
	BaselineP99       time.Duration
	StableP99         time.Duration
	ProductionP99     time.Duration
	CandidateP99      time.Duration
	CPUOverhead       float64
	CPUMeasured       bool
	Elapsed           time.Duration
	SamplingFraction  float64
}

type Verdict struct {
	Pass          bool
	Rejected      bool
	ErrorRate     float64
	MismatchRate  float64
	ProductionP99 float64
	CandidateP99  float64
	Reasons       []string
}

// Evaluate is deliberately pure so all gates can be tested at their exact
// boundaries. A semantic response mismatch counts as a business error: a
// request that does not satisfy the production contract is not healthy.
func Evaluate(m Measurements, l Limits) Verdict {
	v := Verdict{ErrorRate: ratio(m.CandidateFailures, m.Samples)}
	v.ProductionP99 = uplift(m.ProductionP99, m.BaselineP99)
	v.CandidateP99 = uplift(m.CandidateP99, m.StableP99)

	if m.Samples < l.MinSamples {
		v.Reasons = append(v.Reasons, fmt.Sprintf(
			"need %d candidate samples, have %d", l.MinSamples, m.Samples))
		return v
	}
	if v.ErrorRate >= l.ErrorBudget {
		v.Rejected = true
		v.Reasons = append(v.Reasons, fmt.Sprintf(
			"business error rate %.6f is not below %.6f", v.ErrorRate, l.ErrorBudget))
	}
	if m.BaselineP99 <= 0 {
		v.Reasons = append(v.Reasons, "baseline p99 is not available")
	} else {
		if m.StableP99 <= 0 {
			v.Reasons = append(v.Reasons, "current stable p99 is not available")
		} else if p99Budget := maxDuration(
			time.Duration(float64(m.StableP99)*(1+l.P99Uplift)),
			time.Millisecond,
		); m.CandidateP99 > p99Budget {
			v.Rejected = true
			v.Reasons = append(v.Reasons, fmt.Sprintf(
				"candidate p99 %s exceeds allowed %s (stable %s, +%.0f%%)",
				m.CandidateP99, p99Budget, m.StableP99, l.P99Uplift*100))
		}
	}
	if m.CPUMeasured && m.CPUOverhead > l.CPUBudget {
		v.Rejected = true
		v.Reasons = append(v.Reasons, fmt.Sprintf(
			"CPU overhead %.2f%% exceeds %.2f%%",
			m.CPUOverhead*100, l.CPUBudget*100))
	}
	if l.MaxDuration > 0 && m.Elapsed > l.MaxDuration && !m.CPUMeasured {
		v.Rejected = true
		v.Reasons = append(v.Reasons, "CPU overhead could not be measured before acceptance timeout")
	}
	v.Pass = !v.Rejected && len(v.Reasons) == 0
	return v
}

func ratio(numerator, denominator uint64) float64 {
	if denominator == 0 {
		return 0
	}
	return float64(numerator) / float64(denominator)
}

func uplift(observed, baseline time.Duration) float64 {
	if baseline <= 0 {
		return 0
	}
	return (float64(observed) - float64(baseline)) / float64(baseline)
}

func maxDuration(a, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}

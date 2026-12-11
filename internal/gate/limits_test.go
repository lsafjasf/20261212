package gate

import (
	"testing"
	"time"
)

func passingMeasurement() Measurements {
	return Measurements{
		Samples:           10000,
		CandidateFailures: 4,
		BaselineP99:       10 * time.Millisecond,
		StableP99:         10 * time.Millisecond,
		ProductionP99:     10 * time.Millisecond,
		CandidateP99:      10 * time.Millisecond,
		CPUOverhead:       0.10,
		CPUMeasured:       true,
		SamplingFraction:  0.05,
	}
}

func TestErrorRateMustBeStrictlyBelowBudget(t *testing.T) {
	limits := DefaultLimits()
	limits.MinSamples = 10000

	pass := passingMeasurement()
	pass.CandidateFailures = 4
	if verdict := Evaluate(pass, limits); !verdict.Pass {
		t.Fatalf("0.04%% error rate should pass: %+v", verdict)
	}

	boundary := passingMeasurement()
	boundary.CandidateFailures = 5
	verdict := Evaluate(boundary, limits)
	if verdict.Pass || !verdict.Rejected {
		t.Fatalf("0.05%% error rate must be rejected: %+v", verdict)
	}
}

func TestP99CandidateIsComparedWithStableWindow(t *testing.T) {
	limits := DefaultLimits()
	limits.MinSamples = 10000

	pass := passingMeasurement()
	pass.StableP99 = 10 * time.Millisecond
	pass.CandidateP99 = 10799 * time.Microsecond
	if verdict := Evaluate(pass, limits); !verdict.Pass {
		t.Fatalf("7.99%% p99 uplift should pass: %+v", verdict)
	}

	fail := pass
	fail.CandidateP99 = 10801 * time.Microsecond
	if verdict := Evaluate(fail, limits); verdict.Pass || !verdict.Rejected {
		t.Fatalf("8.01%% p99 uplift must be rejected: %+v", verdict)
	}
}

func TestCPUBudget(t *testing.T) {
	limits := DefaultLimits()
	limits.MinSamples = 10000

	pass := passingMeasurement()
	pass.CPUOverhead = 0.15
	if verdict := Evaluate(pass, limits); !verdict.Pass {
		t.Fatalf("15%% CPU overhead should be allowed: %+v", verdict)
	}

	fail := passingMeasurement()
	fail.CPUOverhead = 0.1501
	if verdict := Evaluate(fail, limits); verdict.Pass || !verdict.Rejected {
		t.Fatalf("15.01%% CPU overhead must be rejected: %+v", verdict)
	}
}

func TestMinimumSamplesStayPending(t *testing.T) {
	limits := DefaultLimits()
	measurement := passingMeasurement()
	measurement.Samples = limits.MinSamples - 1
	verdict := Evaluate(measurement, limits)
	if verdict.Pass || verdict.Rejected {
		t.Fatalf("insufficient samples should be pending: %+v", verdict)
	}
}

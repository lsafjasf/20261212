package sim

import (
	"reflect"
	"testing"
)

func TestDefaultScenarioMeetsAcceptanceTargets(t *testing.T) {
	report := Run(DefaultConfig())
	if !report.Pass {
		t.Fatalf("scenario failed: %+v checks=%+v", report.Metrics, report.Checks)
	}
	if report.Metrics.Healthy.SuccessRate < 0.9995 {
		t.Fatalf("healthy success rate %.6f", report.Metrics.Healthy.SuccessRate)
	}
	if report.Metrics.Healthy.P99MS > 120 {
		t.Fatalf("healthy p99 %.2f ms", report.Metrics.Healthy.P99MS)
	}
	if report.Metrics.Buffer.PeakBytes > report.Metrics.Buffer.LimitBytes {
		t.Fatalf("buffer peak %d > limit %d",
			report.Metrics.Buffer.PeakBytes, report.Metrics.Buffer.LimitBytes)
	}
	if report.Metrics.LowTier.MaxWaitMS > 2000.001 {
		t.Fatalf("low-tier wait %.3f ms", report.Metrics.LowTier.MaxWaitMS)
	}
	if report.Metrics.ExistingSessions.ClosedByAdmission != 0 {
		t.Fatal("admission closed an existing session")
	}
	if report.Metrics.Push.Delivered == 0 {
		t.Fatal("no server pushes were delivered")
	}
}

func TestScenarioIsDeterministic(t *testing.T) {
	first := Run(DefaultConfig())
	second := Run(DefaultConfig())
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("simulation is not deterministic:\nfirst=%+v\nsecond=%+v", first, second)
	}
}

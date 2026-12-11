package rangefilter

import (
	"math"
	"testing"
)

func TestPlanParametersMatchesVerifiedGeometry(t *testing.T) {
	plan, err := PlanParameters(125_000, 0.02, DefaultMemoryLimit, 16)
	if err != nil {
		t.Fatalf("PlanParameters: %v", err)
	}
	if plan.BitCount != 1_017_856 {
		t.Fatalf("BitCount = %d, want 1017856", plan.BitCount)
	}
	if plan.HashCount != 6 {
		t.Fatalf("HashCount = %d, want 6", plan.HashCount)
	}
	if math.Abs(plan.TheoreticalFPR-0.0200869190461702) > 1e-12 {
		t.Fatalf("TheoreticalFPR = %.17f", plan.TheoreticalFPR)
	}
	if plan.TotalBytes != 127_488 {
		t.Fatalf("TotalBytes = %d, want 127488", plan.TotalBytes)
	}
	totalFilterBytes := 16 * plan.TotalBytes
	if totalFilterBytes != 2_039_808 {
		t.Fatalf("total filter bytes = %d, want 2039808", totalFilterBytes)
	}
	if totalFilterBytes > DefaultMemoryLimit {
		t.Fatalf("filter memory %d exceeds %d", totalFilterBytes, DefaultMemoryLimit)
	}
}

func TestPlanParametersClampsHeavyWorkloadToMemoryLimit(t *testing.T) {
	plan, err := PlanParameters(8_000_000, 0.001, DefaultMemoryLimit, 16)
	if err != nil {
		t.Fatalf("PlanParameters: %v", err)
	}
	if !plan.MemoryConstrained {
		t.Fatal("expected memory-constrained geometry")
	}
	totalBytes := 16 * plan.TotalBytes
	if totalBytes > DefaultMemoryLimit {
		t.Fatalf("total bytes %d exceeds limit %d", totalBytes, DefaultMemoryLimit)
	}
	if plan.TheoreticalFPR >= fprLimitForTest {
		t.Fatalf("clamped theoretical FPR %.6f is not below 3%%", plan.TheoreticalFPR)
	}
	if plan.HashCount < 1 || plan.HashCount > maxHashProbes {
		t.Fatalf("invalid probe count %d", plan.HashCount)
	}
}

func TestBudgetWithTargetAdvancesGenerationAndValidates(t *testing.T) {
	budget := DefaultBudget()
	next, err := budget.WithTarget(0.01)
	if err != nil {
		t.Fatalf("WithTarget: %v", err)
	}
	if next.Generation != budget.Generation+1 {
		t.Fatalf("generation = %d, want %d", next.Generation, budget.Generation+1)
	}
	if next.TargetFPR != 0.01 {
		t.Fatalf("target = %v", next.TargetFPR)
	}
	for _, target := range []float64{0, -0.01, math.NaN(), math.Inf(1), 2} {
		if _, err := budget.WithTarget(target); err == nil {
			t.Fatalf("expected invalid target %v", target)
		}
	}
}

func TestPlanParametersRejectsEmptySegment(t *testing.T) {
	if _, err := PlanParameters(0, 0.02, DefaultMemoryLimit, 16); err != ErrEmptySegment {
		t.Fatalf("err = %v, want ErrEmptySegment", err)
	}
}

const fprLimitForTest = 0.03

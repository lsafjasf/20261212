package shadow

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"retention-shadow/internal/planfile"
	"retention-shadow/internal/retention"
)

const testWatermark = int64(1_797_033_600) * 1_000_000_000

func testConfig(t *testing.T, count int64) Config {
	t.Helper()
	return Config{
		Window: retention.Window{
			ID:                "test-window",
			StartSequence:     1,
			EndSequence:       count + 1,
			WatermarkUnixNano: testWatermark,
		},
		Policy:   retention.NewPolicy("test-policy", 7_776_000),
		PlanDir:  t.TempDir(),
		PlanName: "window.plan",
		Mode:     ModeAll,
	}
}

// TestShadowVerifyAndExecute proves the happy path: all three stages produce
// identical digests and the delete sink receives exactly the delete count.
func TestShadowVerifyAndExecute(t *testing.T) {
	cfg := testConfig(t, 10_000)
	engine := NewEngine(cfg)
	sink := &RecordingSink{}

	results, err := engine.Run(sink)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	base := results[ModeShadow].Report
	for _, mode := range []Mode{ModeVerify, ModeApply} {
		got := results[mode].Report
		if got.SourceDigest != base.SourceDigest {
			t.Errorf("%s source digest drifted", mode)
		}
		if got.DecisionDigest != base.DecisionDigest {
			t.Errorf("%s decision digest drifted", mode)
		}
		if got.PlanDigest != base.PlanDigest {
			t.Errorf("%s plan digest drifted", mode)
		}
		if got.DeleteCount != base.DeleteCount || got.KeepCount != base.KeepCount {
			t.Errorf("%s counts drifted", mode)
		}
	}
	if sink.Calls() != base.DeleteCount {
		t.Fatalf("sink calls=%d want %d", sink.Calls(), base.DeleteCount)
	}
	if base.DeleteCount == 0 || base.KeepCount == 0 {
		t.Fatalf("expected both deletes and keeps, got %+v", base.Reasons)
	}
}

// TestExecuteRejectsChangedSourceBeforeDelete mutates the source stream
// during recheck and asserts the run fails with zero delete calls.
func TestExecuteRejectsChangedSourceBeforeDelete(t *testing.T) {
	cfg := testConfig(t, 10_000)
	engine := NewEngine(cfg)
	if _, err := engine.Shadow(); err != nil {
		t.Fatalf("shadow: %v", err)
	}
	cfg.TamperSource = true
	engine = NewEngine(cfg)
	sink := &RecordingSink{}

	if _, err := engine.Apply(sink); !errors.Is(err, ErrSourceDrift) {
		t.Fatalf("want ErrSourceDrift, got %v", err)
	}
	if sink.Calls() != 0 {
		t.Fatalf("delete sink called %d times after source drift", sink.Calls())
	}
}

// TestExecuteRejectsPolicyDriftBeforeDelete changes the policy TTL after the
// shadow plan was frozen and asserts no deletion occurs.
func TestExecuteRejectsPolicyDriftBeforeDelete(t *testing.T) {
	cfg := testConfig(t, 10_000)
	engine := NewEngine(cfg)
	if _, err := engine.Shadow(); err != nil {
		t.Fatalf("shadow: %v", err)
	}
	cfg.Policy = retention.NewPolicy("test-policy", 3_600)
	engine = NewEngine(cfg)
	sink := &RecordingSink{}

	if _, err := engine.Apply(sink); !errors.Is(err, ErrPolicyDrift) &&
		!errors.Is(err, ErrPlanDrift) {
		t.Fatalf("want policy/plan drift error, got %v", err)
	}
	if sink.Calls() != 0 {
		t.Fatalf("delete sink called %d times after policy drift", sink.Calls())
	}
}

// TestExecuteRejectsCorruptPlanBeforeDelete flips a bitmap byte on disk and
// asserts the corruption is detected before any delete call.
func TestExecuteRejectsCorruptPlanBeforeDelete(t *testing.T) {
	cfg := testConfig(t, 10_000)
	engine := NewEngine(cfg)
	if _, err := engine.Shadow(); err != nil {
		t.Fatalf("shadow: %v", err)
	}
	path := filepath.Join(cfg.PlanDir, cfg.PlanName)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[100] ^= 0xFF
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}

	engine = NewEngine(cfg)
	sink := &RecordingSink{}
	if _, err := engine.Apply(sink); !errors.Is(err, ErrPlanDrift) &&
		!errors.Is(err, ErrSourceDrift) &&
		!errors.Is(err, planfile.ErrCorruptPlan) {
		t.Fatalf("want corrupt plan error, got %v", err)
	}
	if sink.Calls() != 0 {
		t.Fatalf("delete sink called %d times after plan corruption", sink.Calls())
	}
}

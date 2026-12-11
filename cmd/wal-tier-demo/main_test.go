package main

import (
	"testing"
	"time"
)

func TestRunScenarioSmallAcceptance(t *testing.T) {
	report, err := runScenario(scenarioOptions{
		dir:              t.TempDir(),
		records:          128,
		writers:          4,
		payloadBytes:     32,
		segmentBytes:     1024,
		migrationRateBps: 0,
		switchTimeout:    10 * time.Second,
		recoveryTimeout:  15 * time.Second,
		switchPoll:       time.Millisecond,
	})
	if err != nil {
		t.Fatalf("runScenario: %v", err)
	}
	if !report.Pass {
		t.Fatalf("scenario did not pass: %+v", report.Failures)
	}
	if report.RecordsWritten != 128 || len(report.Failures) != 0 {
		t.Fatalf("unexpected report: records=%d failures=%v", report.RecordsWritten, report.Failures)
	}
	if report.DuplicateSegmentReads != 0 || report.SequenceGaps != 0 || report.PayloadMismatches != 0 {
		t.Fatalf("integrity audit failed: %+v", report)
	}
	if report.Switch.Cutover > report.SwitchBudget {
		t.Fatalf("switch %s > budget %s", report.Switch.Cutover, report.SwitchBudget)
	}
	if report.RecoveryTotal > report.RecoveryBudget {
		t.Fatalf("recovery %s > budget %s", report.RecoveryTotal, report.RecoveryBudget)
	}
}

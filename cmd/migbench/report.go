package main

import (
	"fmt"
	"runtime"
	"time"
)

func gate(name string, passed bool, detail string, value, limit int64) Gate {
	return Gate{Name: name, Passed: passed, Detail: detail, Value: value, Limit: limit}
}

func buildReport(cfg Config, mem MemoryBlock, scale ScaleBlock, chaos ChaosBlock) *Report {
	cut := scale.Migration.Cutover
	ccut := chaos.Cutover
	gates := []Gate{
		gate("scale-row-count",
			scale.DstStats.SnapshotApplied == int64(cfg.Subscriptions),
			fmt.Sprintf("dst rows=%d want=%d", scale.DstStats.SnapshotApplied, cfg.Subscriptions),
			scale.DstStats.SnapshotApplied, int64(cfg.Subscriptions)),

		gate("scale-checksum-exact",
			cut.Reconcile.MatchedBefore && cut.Reconcile.RepairedRows == 0,
			fmt.Sprintf("src=count=%d hash=%d dst=count=%d hash=%d repaired=%d",
				cut.Reconcile.SrcChecksum.Count, cut.Reconcile.SrcChecksum.Hash,
				cut.Reconcile.DstChecksumBefore.Count, cut.Reconcile.DstChecksumBefore.Hash,
				cut.Reconcile.RepairedRows),
			int64(cut.Reconcile.SrcChecksum.Hash), int64(cut.Reconcile.SrcChecksum.Hash)),

		gate("scale-cutover-published",
			cut.Published && !cut.Aborted,
			fmt.Sprintf("published=%v aborted=%v reason=%q", cut.Published, cut.Aborted, cut.Reason),
			boolInt(cut.Published), 1),

		gate("cutover-10s",
			cut.DurationMS <= 10000,
			fmt.Sprintf("cutover=%.0fms budget=10000ms", cut.DurationMS),
			int64(cut.DurationMS), 10000),

		gate("migration-20min",
			scale.WallMS/1000 <= 1200,
			fmt.Sprintf("wall=%.3fs budget=1200s", scale.WallMS/1000),
			int64(scale.WallMS/1000), 1200),

		gate("capacity-model-20min-at-60pct",
			scale.Migration.CapacityModel.MeetsDeadline,
			fmt.Sprintf("projected=%.1fs effective=%.0f/s required=%.0f/s",
				scale.Migration.CapacityModel.ProjectedSeconds,
				scale.Migration.CapacityModel.EffectiveRowsPerSec,
				scale.Migration.CapacityModel.RequiredRowsPerSec),
			int64(scale.Migration.CapacityModel.ProjectedSeconds), 1200),

		gate("chaos-cutover-10s",
			ccut.Published && ccut.DurationMS <= 10000,
			fmt.Sprintf("published=%v duration=%.0fms", ccut.Published, ccut.DurationMS),
			int64(ccut.DurationMS), 10000),

		gate("chaos-no-failed-submissions",
			chaos.FailedSubmissions == 0,
			fmt.Sprintf("attempts=%d failed=%d", chaos.SubmissionAttempts, chaos.FailedSubmissions),
			chaos.FailedSubmissions, 0),

		gate("chaos-no-dispatch-errors",
			chaos.Delivery.DispatchErrors == 0,
			fmt.Sprintf("dispatch errors=%d transient retries=%d",
				chaos.Delivery.DispatchErrors, chaos.Delivery.TransientErrors),
			chaos.Delivery.DispatchErrors, 0),

		gate("registry-op-exactly-once",
			chaos.OpIDsExactlyOnce,
			fmt.Sprintf("unique=%d oldLog=%d newLog=%d",
				chaos.UniqueOps, chaos.OldLogRecords, chaos.NewLogRecords),
			int64(chaos.UniqueOps), int64(chaos.UniqueOps)),

		gate("registry-oracle-match",
			chaos.FinalTableMatches,
			fmt.Sprintf("final target hash=%d count=%d oracle hash=%d count=%d",
				chaos.FinalTargetChecksum.Hash, chaos.FinalTargetChecksum.Count,
				chaos.OracleChecksum.Hash, chaos.OracleChecksum.Count),
			int64(chaos.FinalTargetChecksum.Hash), int64(chaos.OracleChecksum.Hash)),

		gate("chaos-reconcile-clean",
			chaos.ReconcileClean,
			fmt.Sprintf("matchedBefore=%v repaired=%d matchedAfter=%v",
				ccut.Reconcile.MatchedBefore, ccut.Reconcile.RepairedRows,
				ccut.Reconcile.MatchedAfterRepair),
			ccut.Reconcile.RepairedRows, 0),

		gate("delivery-zero-miss-zero-dup",
			chaos.Delivery.DeliveryExact,
			fmt.Sprintf("intents=%d accepted=%d suppressedDupCopies=%d",
				chaos.Delivery.Intents, chaos.Delivery.AcceptedCount,
				chaos.Delivery.DuplicateAcceptsSuppressed),
			chaos.Delivery.AcceptedCount, chaos.Delivery.AcceptedCount),

		gate("chaos-duplicates-exercised",
			chaos.DuplicatesExercised,
			fmt.Sprintf("dupAccepts=%d submissionAttempts=%d uniqueOps=%d",
				chaos.Delivery.DuplicateAcceptsSuppressed,
				chaos.SubmissionAttempts, chaos.UniqueOps),
			chaos.Delivery.DuplicateAcceptsSuppressed, 0),

		gate("memory-512mb",
			mem.VmHWMMB <= float64(cfg.MemoryLimitMB),
			fmt.Sprintf("VmHWM=%.1f MiB sampledPeak=%.1f MiB heap=%.1f MiB",
				mem.VmHWMMB, mem.SampledPeakRSSMB, mem.HeapAllocMB),
			int64(mem.VmHWMMB), int64(cfg.MemoryLimitMB)),
	}

	passed := true
	for _, g := range gates {
		if !g.Passed {
			passed = false
		}
	}
	return &Report{
		GeneratedAt: time.Now().Format(time.RFC3339Nano),
		GoVersion:   runtimeVersion(),
		Passed:      passed,
		Gates:       gates,
		Memory:      mem,
		Scale:       scale,
		Chaos:       chaos,
	}
}

func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

func runtimeVersion() string {
	return runtime.Version()
}

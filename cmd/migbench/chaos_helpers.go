package main

import (
	"time"

	reg "github.com/lsafjasf/20261212/subregistry/internal/registry"
)

func deliveryFault(eventID, subID uint64) bool {
	return (eventID*31+subID*17)%47 == 5
}

// runDelivery fans events out to deterministic subscription groups, including
// retries and duplicate routing so the dedup layer is genuinely exercised.
func runDelivery(tracker *reg.DeliveryTracker, events, seedRows int) {
	const (
		fanOut     = 64
		dupCopies  = 2
		maxRetries = 3
	)
	for e := 0; e < events; e++ {
		eventID := uint64(e + 1)
		base := (e * 13) % seedRows
		for k := 0; k < fanOut; k++ {
			subID := uint64((base + k) % seedRows)
			for attempt := 0; attempt < maxRetries; attempt++ {
				if tracker.Submit(eventID, subID, dupCopies) {
					break
				}
			}
			// Re-routed duplicate dispatches must all be suppressed.
			tracker.Submit(eventID, subID, dupCopies)
		}
	}
}

func assembleChaos(
	src, dst *reg.Cluster,
	cfg Config,
	ops []reg.SubOp,
	cut reg.CutoverReport,
	oracle *reg.Oracle,
	tracker *reg.DeliveryTracker,
	start time.Time,
	failed int64,
	crossDupes int,
	committed int,
) ChaosBlock {
	finalChecksum := dst.Checksum()
	oracleChecksum := oracle.Checksum()
	delivery := tracker.Finalize()
	srcStats := src.Stats()
	dstStats := dst.Stats()

	totalAttempts := srcStats.AppendAttempts + dstStats.AppendAttempts
	dupAccepts := delivery.DuplicateAcceptsSuppressed
	// Exactly-once holds when the target materialized every logical op once
	// and no submission gave up permanently.
	exactlyOnce := failed == 0 && finalChecksum == oracleChecksum &&
		dstStats.ReplayApplied+dstStats.SnapshotApplied >= int64(len(ops)) &&
		committed == len(ops)

	return ChaosBlock{
		Cutover:             cut,
		Events:              cfg.ChaosEvents,
		UniqueOps:           len(ops),
		SubmissionAttempts:  totalAttempts,
		FailedSubmissions:   failed,
		OldLogRecords:       int(src.LastLSN()),
		NewLogRecords:       int(dst.LastLSN()),
		CrossClusterDupes:   crossDupes,
		OpIDsExactlyOnce:    exactlyOnce,
		FinalTableMatches:   finalChecksum == oracleChecksum,
		ReconcileClean:      cut.Reconcile.MatchedBefore && cut.Reconcile.RepairedRows == 0 && cut.Reconcile.MatchedAfterRepair,
		Delivery:            delivery,
		DuplicatesExercised: dupAccepts > 0 && totalAttempts > int64(len(ops)),
		WallMS:              time.Since(start).Seconds() * 1000,
		OracleCount:         oracle.Count(),
		FinalTargetChecksum: finalChecksum,
		OracleChecksum:      oracleChecksum,
		SrcStats:            srcStats,
		DstStats:            dstStats,
	}
}

package main

import (
	"encoding/json"
	"fmt"
	"os"
	"text/tabwriter"
	"time"

	"github.com/lsafjasf/20261212/internal/wal"
)

type scenarioOptions struct {
	dir              string
	records          int
	writers          int
	payloadBytes     int
	segmentBytes     int64
	migrationRateBps int64
	switchTimeout    time.Duration
	recoveryTimeout  time.Duration
	switchPoll       time.Duration
	json             bool
}

type migrationStats struct {
	reports      []wal.SegmentMigrationReport
	segments     int
	bytes        int64
	copyDuration time.Duration
}

type scenarioReport struct {
	Dir                    string           `json:"dir"`
	RecordsRequested       int              `json:"records_requested"`
	RecordsWritten         int              `json:"records_written"`
	Writers                int              `json:"writers"`
	PayloadBytes           int              `json:"payload_bytes"`
	SegmentBytes           int64            `json:"segment_bytes"`
	Switch                 wal.SwitchReport `json:"switch"`
	SwitchBudget           time.Duration    `json:"switch_budget"`
	SwitchWithinBudget     bool             `json:"switch_within_budget"`
	WriteDuration          time.Duration    `json:"write_duration"`
	WriteRecordsPerSecond  float64          `json:"write_records_per_second"`
	MigrationSegments      int              `json:"migration_segments"`
	MigrationBytes         int64            `json:"migration_bytes"`
	MigrationCopyDuration  time.Duration    `json:"migration_copy_duration"`
	MigrationThroughputBps float64          `json:"migration_throughput_bps"`
	MigrationRateCapBps    int64            `json:"migration_rate_cap_bps"`
	OpenDuration           time.Duration    `json:"open_duration"`
	RecoverDuration        time.Duration    `json:"recover_duration"`
	RecoveryTotal          time.Duration    `json:"recovery_total"`
	RecoveryBudget         time.Duration    `json:"recovery_budget"`
	RecoveryWithinBudget   bool             `json:"recovery_within_budget"`
	SegmentsCatalog        int              `json:"segments_catalog"`
	SegmentsRead           int              `json:"segments_read"`
	DuplicateSegmentReads  int              `json:"duplicate_segment_reads"`
	SequenceGaps           int              `json:"sequence_gaps"`
	PayloadMismatches      int              `json:"payload_mismatches"`
	ChecksumFailures       int              `json:"checksum_failures"`
	FinalTiers             map[string]int   `json:"final_tiers"`
	Pass                   bool             `json:"pass"`
	Failures               []string         `json:"failures"`
}

func printJSONReport(report *scenarioReport) error {
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(report)
}

func printHumanReport(report *scenarioReport) {
	w := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(w, "WAL online tier-switch acceptance")
	fmt.Fprintf(w, "directory\t%s\n", report.Dir)
	fmt.Fprintf(w, "records written\t%d (requested %d, %d writers)\n", report.RecordsWritten, report.RecordsRequested, report.Writers)
	fmt.Fprintf(w, "write throughput\t%.0f records/s over %s\n", report.WriteRecordsPerSecond, report.WriteDuration)
	fmt.Fprintf(w, "switch cutover\t%s (budget %s, pass=%v)\n", report.Switch.Cutover, report.SwitchBudget, report.SwitchWithinBudget)
	fmt.Fprintf(w, "switch route\t%s -> %s epoch %d\n", report.Switch.FromTier, report.Switch.ToTier, report.Switch.Epoch)
	fmt.Fprintf(w, "migration\t%d segments, %.2f MiB, copy %s, %.2f MiB/s (cap %.2f MiB/s)\n",
		report.MigrationSegments, mib(float64(report.MigrationBytes)), report.MigrationCopyDuration,
		mib(report.MigrationThroughputBps), mib(float64(report.MigrationRateCapBps)))
	fmt.Fprintf(w, "recovery\topen=%s replay=%s total=%s (budget %s, pass=%v)\n",
		report.OpenDuration, report.RecoverDuration, report.RecoveryTotal, report.RecoveryBudget, report.RecoveryWithinBudget)
	fmt.Fprintf(w, "read audit\tsegments=%d catalog=%d duplicate=%d gaps=%d payload_mismatches=%d checksum_failures=%d\n",
		report.SegmentsRead, report.SegmentsCatalog, report.DuplicateSegmentReads, report.SequenceGaps,
		report.PayloadMismatches, report.ChecksumFailures)
	fmt.Fprintf(w, "final tier counts\t")
	for tier, count := range report.FinalTiers {
		fmt.Fprintf(w, "%s=%d ", tier, count)
	}
	fmt.Fprintln(w)
	if report.Pass {
		fmt.Fprintln(w, "RESULT: PASS")
	} else {
		fmt.Fprintln(w, "RESULT: FAIL")
		for _, failure := range report.Failures {
			fmt.Fprintf(w, "- %s\n", failure)
		}
	}
	_ = w.Flush()
}

func mib(bytes float64) float64 { return bytes / (1 << 20) }

package wal

import (
	"fmt"
	"time"
)

// RecoveryReport is the result of replaying and verifying a catalog.
type RecoveryReport struct {
	Duration              time.Duration `json:"duration"`
	ManifestSegments      int           `json:"manifest_segments"`
	SegmentsRead          int           `json:"segments_read"`
	Records               uint64        `json:"records"`
	LastSeq               uint64        `json:"last_seq"`
	DuplicateSegmentReads int           `json:"duplicate_segment_reads"`
	SequenceGaps          int           `json:"sequence_gaps"`
	ChecksumFailures      []uint64      `json:"checksum_failures,omitempty"`
}

// Recover replays every segment in order, verifies frame CRCs and global
// sequence continuity, and compares sealed file SHA-256 digests with the
// catalog. Active-tail repair is performed by Open.
func (w *WAL) Recover() (RecoveryReport, error) {
	started := time.Now()
	audit, err := w.ScanRecords(nil)
	if err != nil {
		return RecoveryReport{Duration: time.Since(started),
			SegmentsRead: audit.SegmentReads, Records: uint64(audit.Records),
			DuplicateSegmentReads: audit.DuplicateSegmentReads,
			SequenceGaps:          len(audit.SequenceGaps)}, err
	}

	w.mu.RLock()
	catalog := w.manifest.snapshot()
	w.mu.RUnlock()
	report := RecoveryReport{
		Duration:              time.Since(started),
		ManifestSegments:      len(catalog),
		SegmentsRead:          audit.SegmentReads,
		Records:               uint64(audit.Records),
		DuplicateSegmentReads: audit.DuplicateSegmentReads,
		SequenceGaps:          len(audit.SequenceGaps),
		ChecksumFailures:      []uint64{},
	}
	if report.Records > 0 {
		report.LastSeq = report.Records - 1
	}

	for _, info := range catalog {
		if info.SHA256 == "" {
			continue
		}
		tier, tierErr := w.tier(info.Tier)
		if tierErr != nil {
			return report, tierErr
		}
		digest, size, hashErr := hashTierFile(tier, info.Name)
		if hashErr != nil {
			return report, fmt.Errorf("wal: recovery hash %s: %w", info.Name, hashErr)
		}
		if digest != info.SHA256 || size != info.Size {
			report.ChecksumFailures = append(report.ChecksumFailures, info.ID)
		}
	}
	if len(report.ChecksumFailures) > 0 {
		return report, fmt.Errorf("%w: segments %v", ErrMigrationChecksum, report.ChecksumFailures)
	}
	report.Duration = time.Since(started)
	return report, nil
}

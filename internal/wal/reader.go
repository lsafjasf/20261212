package wal

import (
	"errors"
	"fmt"
)

var (
	// ErrSequenceGap means global record sequences are not contiguous.
	ErrSequenceGap = errors.New("wal: non-contiguous record sequence")
	// ErrDuplicateSegmentRead means the catalog exposes one segment twice.
	ErrDuplicateSegmentRead = errors.New("wal: duplicate segment catalog entry")
)

// SegmentReadAudit records one logical segment read.
type SegmentReadAudit struct {
	SegmentID int64        `json:"segment_id"`
	Name      string       `json:"name"`
	Tier      string       `json:"tier"`
	State     SegmentState `json:"state"`
	Records   int          `json:"records"`
	Bytes     int64        `json:"bytes"`
}

// ReadAudit proves the read path touched each catalog segment at most once.
type ReadAudit struct {
	Segments              []SegmentReadAudit `json:"segments"`
	SegmentReads          int                `json:"segment_reads"`
	DuplicateSegmentReads int                `json:"duplicate_segment_reads"`
	SequenceGaps          []uint64           `json:"sequence_gaps,omitempty"`
	Records               int                `json:"records"`
}

// ScanRecords visits records in global segment and sequence order. The catalog
// snapshot is taken once; each segment is opened only through its single
// authoritative Tier.
func (w *WAL) ScanRecords(visit func(Record) error) (ReadAudit, error) {
	w.mu.RLock()
	catalog := w.manifest.snapshot()
	w.mu.RUnlock()

	audit := ReadAudit{Segments: []SegmentReadAudit{}}
	seen := make(map[uint64]string, len(catalog))
	expectedSeq := uint64(0)

	for _, info := range catalog {
		if previousTier, exists := seen[info.ID]; exists {
			audit.DuplicateSegmentReads++
			return audit, fmt.Errorf("%w: segment %d at %q and %q",
				ErrDuplicateSegmentRead, info.ID, previousTier, info.Tier)
		}
		seen[info.ID] = info.Tier

		tier, err := w.tier(info.Tier)
		if err != nil {
			return audit, err
		}
		result, err := scanSegment(tier, info)
		if err != nil {
			return audit, err
		}
		audit.SegmentReads++
		audit.Segments = append(audit.Segments, SegmentReadAudit{
			SegmentID: int64(info.ID), Name: info.Name, Tier: info.Tier,
			State: info.State, Records: len(result.Records), Bytes: result.ValidEnd,
		})
		audit.Records += len(result.Records)

		for _, rec := range result.Records {
			if rec.SegmentID != info.ID {
				return audit, fmt.Errorf("wal: frame segment %d in catalog segment %d",
					rec.SegmentID, info.ID)
			}
			if rec.Seq != expectedSeq {
				audit.SequenceGaps = append(audit.SequenceGaps, expectedSeq)
				return audit, fmt.Errorf("%w: expected %d got %d in %s",
					ErrSequenceGap, expectedSeq, rec.Seq, info.Name)
			}
			expectedSeq++
			if visit != nil {
				if err := visit(rec); err != nil {
					return audit, err
				}
			}
		}
	}
	return audit, nil
}

// ReadAll returns every record in WAL order.
func (w *WAL) ReadAll() ([]Record, ReadAudit, error) {
	records := make([]Record, 0)
	audit, err := w.ScanRecords(func(rec Record) error {
		payload := make([]byte, len(rec.Payload))
		copy(payload, rec.Payload)
		records = append(records, Record{
			SegmentID: rec.SegmentID,
			Seq:       rec.Seq,
			Payload:   payload,
		})
		return nil
	})
	return records, audit, err
}

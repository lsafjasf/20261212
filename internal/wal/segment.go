package wal

import (
	"fmt"
	"io"
	"os"
)

// SegmentWriter appends framed records to one immutable-on-rotation segment.
// All calls are serialized by WAL.mu.
type SegmentWriter struct {
	tier        Tier
	file        File
	id          uint64
	startSeq    uint64
	lastSeq     uint64
	size        int64
	syncEach    bool
	hasRecord   bool
	recordCount int
}

func newSegmentWriter(tier Tier, info SegmentInfo, syncEach bool) (*SegmentWriter, error) {
	file, err := tier.OpenFile(info.Name, os.O_WRONLY|os.O_CREATE|os.O_TRUNC)
	if err != nil {
		return nil, fmt.Errorf("wal: create segment %s: %w", info.Name, err)
	}
	if err := tier.SyncDirectory(); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("wal: sync tier directory for %s: %w", info.Name, err)
	}
	return &SegmentWriter{
		tier:     tier,
		file:     file,
		id:       info.ID,
		size:     0,
		syncEach: syncEach,
	}, nil
}

func reopenSegmentWriter(tier Tier, info SegmentInfo, syncEach bool) (*SegmentWriter, error) {
	file, err := tier.OpenFile(info.Name, os.O_WRONLY)
	if err != nil {
		return nil, fmt.Errorf("wal: reopen segment %s: %w", info.Name, err)
	}
	if _, err := file.Seek(0, io.SeekEnd); err != nil {
		_ = file.Close()
		return nil, err
	}
	stat, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	return &SegmentWriter{
		tier:     tier,
		file:     file,
		id:       info.ID,
		size:     stat.Size(),
		syncEach: syncEach,
	}, nil
}

func (s *SegmentWriter) append(rec Record) error {
	if rec.SegmentID != s.id {
		return fmt.Errorf("wal: segment id mismatch: writer=%d record=%d", s.id, rec.SegmentID)
	}
	frame, err := encodeFrame(nil, rec)
	if err != nil {
		return err
	}
	n, err := s.file.Write(frame)
	if err != nil {
		return fmt.Errorf("wal: write segment %s: %w", SegmentName(s.id), err)
	}
	if n != len(frame) {
		return io.ErrShortWrite
	}
	if !s.hasRecord {
		s.startSeq = rec.Seq
		s.hasRecord = true
	}
	s.lastSeq = rec.Seq
	s.recordCount++
	s.size += int64(n)
	if s.syncEach {
		if err := s.file.Sync(); err != nil {
			return fmt.Errorf("wal: sync segment %s: %w", SegmentName(s.id), err)
		}
	}
	return nil
}

func (s *SegmentWriter) sync() error { return s.file.Sync() }

func (s *SegmentWriter) close() error {
	if err := s.file.Sync(); err != nil {
		_ = s.file.Close()
		return fmt.Errorf("wal: sync closing segment %s: %w", SegmentName(s.id), err)
	}
	return s.file.Close()
}

func (s *SegmentWriter) sizeBytes() int64 { return s.size }

// SegmentRecovery summarizes active-tail repair.
type SegmentRecovery struct {
	RecordCount int
	LastSeq     uint64
	ValidBytes  int64
	Truncated   bool
}

// recoverActiveSegment scans the writable active segment and removes a torn
// partial frame at the tail. A complete but invalid frame is corruption and
// is not truncated automatically.
func recoverActiveSegment(tier Tier, info SegmentInfo) (SegmentRecovery, error) {
	file, err := tier.OpenFile(info.Name, os.O_RDWR)
	if err != nil {
		return SegmentRecovery{}, fmt.Errorf("wal: open active %s: %w", info.Name, err)
	}
	defer file.Close()

	result, err := ScanFrames(file)
	if err != nil {
		return SegmentRecovery{}, &CorruptSegmentError{
			SegmentID: info.ID, Name: info.Name, Err: err,
		}
	}
	recovery := SegmentRecovery{RecordCount: len(result.Records), ValidBytes: result.ValidEnd}
	if len(result.Records) > 0 {
		recovery.LastSeq = result.Records[len(result.Records)-1].Seq
	}
	if result.PartialTail {
		if err := file.Truncate(result.ValidEnd); err != nil {
			return recovery, fmt.Errorf("wal: truncate torn tail %s: %w", info.Name, err)
		}
		if err := file.Sync(); err != nil {
			return recovery, fmt.Errorf("wal: sync truncation %s: %w", info.Name, err)
		}
		recovery.Truncated = true
	}
	return recovery, nil
}

func scanSegment(tier Tier, info SegmentInfo) (ScanResult, error) {
	file, err := tier.OpenFile(info.Name, os.O_RDONLY)
	if err != nil {
		return ScanResult{}, fmt.Errorf("wal: open segment %s: %w", info.Name, err)
	}
	defer file.Close()
	result, err := ScanFrames(file)
	if err != nil {
		return result, &CorruptSegmentError{SegmentID: info.ID, Name: info.Name, Err: err}
	}
	return result, nil
}

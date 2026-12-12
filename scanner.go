package tailreplica

import (
	"errors"
	"fmt"
	"io"
	"os"
	"time"
)

const DefaultMaxPayload = 64 << 20

type ScanExpectation struct {
	LSN   uint64
	TxnID uint64
}

type Transaction struct {
	TxnID          uint64 `json:"txn_id"`
	BeginLSN       uint64 `json:"begin_lsn"`
	CommitLSN      uint64 `json:"commit_lsn"`
	CommitUnixNano int64  `json:"commit_unix_nano"`
	Records        int    `json:"records"`
	Frames         int    `json:"frames"`
	StartOffset    int64  `json:"start_offset"`
	EndOffset      int64  `json:"end_offset"`
}

type ScanStats struct {
	StartOffset        int64  `json:"start_offset"`
	EndOffset          int64  `json:"end_offset"`
	CommittedOffset    int64  `json:"committed_offset"`
	Transactions       int    `json:"transactions"`
	Frames             int    `json:"frames"`
	LastLSN            uint64 `json:"last_lsn"`
	LastTxnID          uint64 `json:"last_txn_id"`
	PartialTxnBytes    int64  `json:"partial_txn_bytes"`
	ValidationErrors   int    `json:"validation_errors"`
	HalfVisibleTxns    int    `json:"half_visible_transactions"`
	DuplicateLSN       int    `json:"duplicate_lsns"`
	LSNContinuityError int    `json:"lsn_continuity_errors"`
}

func (s *ScanStats) add(other ScanStats) {
	if s.EndOffset == 0 {
		s.StartOffset = other.StartOffset
	}
	s.EndOffset = other.EndOffset
	if other.CommittedOffset > s.CommittedOffset {
		s.CommittedOffset = other.CommittedOffset
	}
	s.Transactions += other.Transactions
	s.Frames += other.Frames
	s.LastLSN = other.LastLSN
	s.LastTxnID = other.LastTxnID
	s.PartialTxnBytes = other.PartialTxnBytes
	s.ValidationErrors += other.ValidationErrors
	s.HalfVisibleTxns += other.HalfVisibleTxns
	s.DuplicateLSN += other.DuplicateLSN
	s.LSNContinuityError += other.LSNContinuityError
}

type Prefix struct {
	Transactions []Transaction `json:"transactions"`
	Stats        ScanStats     `json:"stats"`
}

func ReadPrefix(path string) (Prefix, error) {
	file, err := os.Open(path)
	if err != nil {
		return Prefix{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return Prefix{}, err
	}
	if info.Size() == 0 {
		return Prefix{}, nil
	}
	data := make([]byte, info.Size())
	if _, err := io.ReadFull(file, data); err != nil {
		return Prefix{}, err
	}
	return ReadPrefixBytes(data)
}

func ReadPrefixBytes(data []byte) (Prefix, error) {
	prefix := Prefix{
		Transactions: make([]Transaction, 0, len(data)/(FrameHeaderSize*4)),
	}
	stats, err := ScanBytes(data, 0, ScanExpectation{}, 0, func(txn *Transaction) error {
		prefix.Transactions = append(prefix.Transactions, *txn)
		return nil
	})
	prefix.Stats = stats
	return prefix, err
}

// ScanBytes validates frames and invokes onCommit only after a complete COMMIT
// frame has been observed. A partial frame or uncommitted transaction at the
// end of data is a normal tail condition, not an error.
func ScanBytes(data []byte, baseOffset int64, expect ScanExpectation, maxPayload uint32, onCommit func(*Transaction) error) (ScanStats, error) {
	if maxPayload == 0 {
		maxPayload = DefaultMaxPayload
	}
	stats := ScanStats{
		StartOffset:     baseOffset,
		CommittedOffset: baseOffset,
		LastLSN:         expect.LSN,
		LastTxnID:       expect.TxnID,
	}
	pos := 0
	seenLSN := expect.LSN
	var cur Transaction
	var open bool
	for pos < len(data) {
		frameStart := pos
		if len(data)-pos < FrameHeaderSize {
			stats.PartialTxnBytes = int64(len(data)) - (stats.CommittedOffset - baseOffset)
			break
		}
		headerBytes := data[pos : pos+FrameHeaderSize]
		h, err := decodeHeader(headerBytes)
		if err != nil {
			return stats, fmt.Errorf("offset %d: %w", baseOffset+int64(pos), err)
		}
		if h.PayloadLength > maxPayload {
			return stats, fmt.Errorf("offset %d: %w: payload=%d limit=%d", baseOffset+int64(pos), ErrTransactionBig, h.PayloadLength, maxPayload)
		}
		frameEnd := pos + FrameHeaderSize + int(h.PayloadLength)
		if frameEnd > len(data) {
			stats.PartialTxnBytes = int64(len(data)) - (stats.CommittedOffset - baseOffset)
			break
		}
		payload := data[pos+FrameHeaderSize : frameEnd]
		if err := verifyPayload(h, headerBytes, payload); err != nil {
			return stats, fmt.Errorf("offset %d: %w", baseOffset+int64(pos), err)
		}
		if h.LSN <= seenLSN {
			stats.DuplicateLSN++
			return stats, fmt.Errorf("offset %d: lsn %d after %d: %w", baseOffset+int64(pos), h.LSN, seenLSN, ErrDuplicateLSN)
		}
		if seenLSN != 0 && h.LSN != seenLSN+1 {
			stats.LSNContinuityError++
			return stats, fmt.Errorf("offset %d: lsn gap %d after %d", baseOffset+int64(pos), h.LSN, seenLSN)
		}
		seenLSN = h.LSN

		switch h.Type {
		case FrameBegin:
			if open {
				return stats, fmt.Errorf("offset %d: nested BEGIN for txn %d", baseOffset+int64(pos), cur.TxnID)
			}
			if h.RecordIndex != 0 || h.PayloadLength != 0 {
				return stats, fmt.Errorf("offset %d: malformed BEGIN", baseOffset+int64(pos))
			}
			if stats.LastTxnID != 0 && h.TxnID != stats.LastTxnID+1 {
				return stats, fmt.Errorf("offset %d: txn gap %d after %d", baseOffset+int64(pos), h.TxnID, stats.LastTxnID)
			}
			cur = Transaction{
				TxnID:       h.TxnID,
				BeginLSN:    h.LSN,
				StartOffset: baseOffset + int64(frameStart),
				Records:     0,
				Frames:      1,
			}
			open = true
		case FrameData:
			if !open || h.TxnID != cur.TxnID {
				return stats, fmt.Errorf("offset %d: DATA without matching BEGIN", baseOffset+int64(pos))
			}
			if h.RecordIndex != uint32(cur.Records+1) {
				return stats, fmt.Errorf("offset %d: record index %d after %d", baseOffset+int64(pos), h.RecordIndex, cur.Records)
			}
			if h.PayloadLength == 0 {
				return stats, fmt.Errorf("offset %d: empty DATA payload", baseOffset+int64(pos))
			}
			cur.Records++
			cur.Frames++
		case FrameCommit:
			if !open || h.TxnID != cur.TxnID {
				return stats, fmt.Errorf("offset %d: COMMIT without matching BEGIN", baseOffset+int64(pos))
			}
			if h.RecordIndex != uint32(cur.Records+1) || h.PayloadLength != 0 {
				return stats, fmt.Errorf("offset %d: malformed COMMIT", baseOffset+int64(pos))
			}
			cur.CommitLSN = h.LSN
			cur.CommitUnixNano = h.CommitUnixNano
			cur.Frames++
			cur.EndOffset = baseOffset + int64(frameEnd)
			stats.Transactions++
			stats.Frames += cur.Frames
			stats.CommittedOffset = cur.EndOffset
			stats.LastLSN = cur.CommitLSN
			stats.LastTxnID = cur.TxnID
			stats.PartialTxnBytes = 0
			open = false
			if onCommit != nil {
				if err := onCommit(&cur); err != nil {
					return stats, err
				}
			}
		}
		pos = frameEnd
	}
	stats.EndOffset = baseOffset + int64(len(data))
	if open {
		stats.PartialTxnBytes = int64(len(data)) - (stats.CommittedOffset - baseOffset)
		stats.HalfVisibleTxns = 0
	}
	return stats, nil
}

type FollowOptions struct {
	Interval    time.Duration
	IdleTimeout time.Duration
	StopAfter   int
	MaxPayload  uint32
}

type Followed struct {
	Transaction Transaction
	ReadAt      time.Time
	Latency     time.Duration
}

// Follow tails an append-only log. It keeps its own offsets and expected LSN,
// so a reader never advances over an uncommitted transaction.
func Follow(path string, offset int64, expect ScanExpectation, opts FollowOptions, ctxDone <-chan struct{}, onTxn func(Followed) error) (ScanStats, error) {
	if opts.Interval <= 0 {
		opts.Interval = 5 * time.Millisecond
	}
	var total ScanStats
	lastProgress := time.Now()
	for {
		file, err := os.Open(path)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				select {
				case <-ctxDone:
					return total, nil
				case <-time.After(opts.Interval):
					continue
				}
			}
			return total, err
		}
		info, err := file.Stat()
		if err != nil {
			file.Close()
			return total, err
		}
		if info.Size() <= offset {
			file.Close()
			if opts.IdleTimeout > 0 && time.Since(lastProgress) >= opts.IdleTimeout {
				return total, nil
			}
			select {
			case <-ctxDone:
				return total, nil
			case <-time.After(opts.Interval):
				continue
			}
		}
		n := info.Size() - offset
		buf := make([]byte, n)
		read, readErr := file.ReadAt(buf, offset)
		file.Close()
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return total, readErr
		}
		if int64(read) != n {
			return total, io.ErrUnexpectedEOF
		}
		readAt := time.Now()
		chunk, err := ScanBytes(buf[:n], offset, expect, opts.MaxPayload, func(txn *Transaction) error {
			latency := time.Duration(0)
			if txn.CommitUnixNano > 0 {
				latency = readAt.Sub(time.Unix(0, txn.CommitUnixNano))
			}
			if onTxn != nil {
				if err := onTxn(Followed{Transaction: *txn, ReadAt: readAt, Latency: latency}); err != nil {
					return err
				}
			}
			expect.LSN = txn.CommitLSN
			expect.TxnID = txn.TxnID
			return nil
		})
		if err != nil {
			return total, err
		}
		total.add(chunk)
		progressed := chunk.CommittedOffset > offset
		if progressed {
			offset = chunk.CommittedOffset
			lastProgress = time.Now()
		}
		if opts.StopAfter > 0 && total.Transactions >= opts.StopAfter {
			return total, nil
		}
		select {
		case <-ctxDone:
			return total, nil
		default:
		}
		if !progressed {
			select {
			case <-ctxDone:
				return total, nil
			case <-time.After(opts.Interval):
			}
		}
	}
}

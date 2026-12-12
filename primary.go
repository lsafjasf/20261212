package tailreplica

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

type WriteOptions struct {
	Dir          string
	Transactions int
	Records      int
	PayloadBytes int
	Interval     time.Duration
	Fsync        bool
	SummaryPath  string
}

type WriteSummary struct {
	Path          string `json:"path"`
	Transactions  int    `json:"transactions"`
	Records       int    `json:"records_per_txn"`
	PayloadBytes  int    `json:"payload_bytes"`
	TotalBytes    int64  `json:"total_bytes"`
	LastTxnID     uint64 `json:"last_txn_id"`
	LastCommitLSN uint64 `json:"last_commit_lsn"`
	ElapsedNanos  int64  `json:"elapsed_ns"`
	Fsync         bool   `json:"fsync"`
}

func WriteTransactions(opts WriteOptions) (WriteSummary, error) {
	summary := WriteSummary{
		Path:         filepath.Join(opts.Dir, "wal.log"),
		Transactions: opts.Transactions,
		Records:      opts.Records,
		PayloadBytes: opts.PayloadBytes,
		Fsync:        opts.Fsync,
	}
	if opts.Transactions < 0 || opts.Records < 1 || opts.PayloadBytes < 1 {
		return summary, fmt.Errorf("transactions must be >= 0; records and payload bytes must be > 0")
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return summary, err
	}
	file, err := os.OpenFile(summary.Path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return summary, err
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return summary, err
	}
	var nextLSN, nextTxn uint64 = 1, 1
	if info.Size() > 0 {
		data := make([]byte, info.Size())
		if _, err := file.ReadAt(data, 0); err != nil {
			return summary, err
		}
		stats, scanErr := ScanBytes(data, 0, ScanExpectation{}, 0, nil)
		if scanErr != nil {
			return summary, scanErr
		}
		if stats.CommittedOffset != info.Size() {
			return summary, fmt.Errorf("log has an uncommitted tail at offset %d", stats.CommittedOffset)
		}
		nextLSN = stats.LastLSN + 1
		nextTxn = stats.LastTxnID + 1
		if _, err := file.Seek(info.Size(), 0); err != nil {
			return summary, err
		}
	}

	start := time.Now()
	payload := make([]byte, opts.PayloadBytes)
	txnBytes := make([]byte, 0, (opts.Records+2)*FrameHeaderSize+opts.Records*opts.PayloadBytes)
	for n := 0; n < opts.Transactions; n++ {
		txnID := nextTxn + uint64(n)
		txnBytes = txnBytes[:0]
		var err error
		txnBytes, err = appendFrame(txnBytes, FrameHeader{
			Type: FrameBegin, LSN: nextLSN, TxnID: txnID,
		}, nil)
		if err != nil {
			return summary, err
		}
		nextLSN++
		for record := 1; record <= opts.Records; record++ {
			fillPayload(payload, txnID, record)
			txnBytes, err = appendFrame(txnBytes, FrameHeader{
				Type:          FrameData,
				LSN:           nextLSN,
				TxnID:         txnID,
				RecordIndex:   uint32(record),
				PayloadLength: uint32(len(payload)),
			}, payload)
			if err != nil {
				return summary, err
			}
			nextLSN++
		}
		commitTime := time.Now()
		txnBytes, err = appendFrame(txnBytes, FrameHeader{
			Type:           FrameCommit,
			LSN:            nextLSN,
			TxnID:          txnID,
			RecordIndex:    uint32(opts.Records + 1),
			CommitUnixNano: commitTime.UnixNano(),
		}, nil)
		if err != nil {
			return summary, err
		}
		if err := writeAll(file, txnBytes); err != nil {
			return summary, err
		}
		if opts.Fsync {
			if err := file.Sync(); err != nil {
				return summary, err
			}
		}
		summary.LastTxnID = txnID
		summary.LastCommitLSN = nextLSN
		nextLSN++
		if opts.Interval > 0 && n+1 < opts.Transactions {
			time.Sleep(opts.Interval)
		}
	}
	summary.ElapsedNanos = time.Since(start).Nanoseconds()
	if err := file.Sync(); err != nil {
		return summary, err
	}
	info, err = file.Stat()
	if err != nil {
		return summary, err
	}
	summary.TotalBytes = info.Size()
	if opts.SummaryPath != "" {
		if err := writeJSON(opts.SummaryPath, summary); err != nil {
			return summary, err
		}
	}
	return summary, nil
}

func appendFrame(dst []byte, h FrameHeader, payload []byte) ([]byte, error) {
	if h.Version == 0 {
		h.Version = FrameVersion
	}
	if h.PayloadLength == 0 && len(payload) > 0 {
		h.PayloadLength = uint32(len(payload))
	}
	start := len(dst)
	need := FrameHeaderSize + len(payload)
	if cap(dst)-start < need {
		grown := make([]byte, start, start+need)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:start+need]
	encoded, err := encodeFrame(dst[start:start], h, payload)
	if err != nil {
		return dst[:start], err
	}
	copy(dst[start:], encoded)
	return dst, nil
}

func fillPayload(dst []byte, txnID uint64, record int) {
	base := byte(txnID*31 + uint64(record*17))
	for i := range dst {
		dst[i] = base + byte(i*13)
	}
}

func writeAll(file *os.File, data []byte) error {
	for len(data) > 0 {
		n, err := file.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return fmt.Errorf("short write")
		}
		data = data[n:]
	}
	return nil
}

func writeJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

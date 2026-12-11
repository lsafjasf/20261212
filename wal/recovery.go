package wal

import "os"

// Transaction is a recovered committed WAL record.
type Transaction struct {
	Offset        int64
	Index         int
	LSN           uint64
	BatchID       uint64
	Sequence      uint32
	FormatVersion byte
	RecordVersion byte
	Flags         byte
	Payload       []byte
}

// Recovery is the result of replaying a WAL image.
type Recovery struct {
	Transactions []Transaction
	Corruptions  []Corruption
	Scan         *ScanResult
}

// RecoverBytes validates and replays all healthy blocks in physical order.
func RecoverBytes(data []byte) *Recovery {
	scan := ScanBytes(data)
	transactions := make([]Transaction, 0, len(scan.Blocks))
	for _, block := range scan.Blocks {
		transactions = append(transactions, Transaction{
			Offset:        block.Offset,
			Index:         block.Index,
			LSN:           block.Header.LSN,
			BatchID:       block.Header.BatchID,
			Sequence:      block.Header.Sequence,
			FormatVersion: block.Header.FormatVersion,
			RecordVersion: block.Header.RecordVersion,
			Flags:         block.Header.Flags,
			Payload:       block.Payload,
		})
	}
	return &Recovery{Transactions: transactions, Corruptions: scan.Corruptions, Scan: scan}
}

// RecoverFile reads, validates and replays a WAL file.
func RecoverFile(path string) (*Recovery, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return RecoverBytes(data), nil
}

// MemoryStore is a tiny replay target keyed by LSN.
type MemoryStore struct {
	Records map[uint64]Transaction
}

// NewMemoryStore creates an empty replay store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{Records: make(map[uint64]Transaction)}
}

// Apply stores the latest transaction for an LSN.
func (s *MemoryStore) Apply(tx Transaction) {
	s.Records[tx.LSN] = tx
}

// ReplayBytes scans and applies healthy transactions directly to store.
func ReplayBytes(data []byte, store *MemoryStore) *ScanResult {
	return scanFrames(data, func(block Block) {
		if store == nil {
			return
		}
		store.Apply(Transaction{
			Offset:        block.Offset,
			Index:         block.Index,
			LSN:           block.Header.LSN,
			BatchID:       block.Header.BatchID,
			Sequence:      block.Header.Sequence,
			FormatVersion: block.Header.FormatVersion,
			RecordVersion: block.Header.RecordVersion,
			Flags:         block.Header.Flags,
			Payload:       block.Payload,
		})
	})
}

// ReplayPayloads scans healthy blocks and stores payload slices keyed by LSN.
// It is a low-allocation replay path for throughput measurements.
func ReplayPayloads(data []byte) (map[uint64][]byte, *ScanResult) {
	records := make(map[uint64][]byte)
	result := scanFrames(data, func(block Block) {
		records[block.Header.LSN] = block.Payload
	})
	return records, result
}

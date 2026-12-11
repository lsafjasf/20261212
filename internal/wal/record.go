package wal

import "time"

// Record is one durable WAL entry.
//
// Payload aliases a scanner-owned buffer when delivered by Replay. A callback
// that needs to retain it must copy it.
type Record struct {
	LSN       uint64
	TxnID     uint64
	Kind      Kind
	Layout    Layout
	Timestamp time.Time
	Payload   []byte
}

// RecoveryInfo describes a completed scan.
type RecoveryInfo struct {
	Segments      int
	DataRecords   uint64
	SwitchRecords uint64
	Bytes         int64
	LastLSN       uint64
	LastLayout    Layout
	TornTailBytes int64
	FirstSegment  string
	LastSegment   string
}

type switchMeta struct {
	From    Layout
	To      Layout
	PrevLSN uint64
}

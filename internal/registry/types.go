package registry

// OpKind enumerates the mutating operations recorded in a cluster log.
type OpKind uint8

const (
	OpRegister OpKind = 1
	OpRevoke   OpKind = 2
)

// Row is the compact on-disk shape of one subscription registration.
// Revision is the logical version used by stale-write rejection.
type Row struct {
	ID       uint64
	Topic    uint32
	Revision uint64
	Active   bool
}

// Record is one immutable log entry. LSN is assigned by the cluster.
type Record struct {
	LSN      uint64
	OpID     uint64
	Kind     OpKind
	Row      Row
	Revision uint64
}

// Checksum is an order-independent fingerprint of a live row set.
type Checksum struct {
	Count uint64 `json:"count"`
	Hash  uint64 `json:"hash"`
}

// ClusterStats mirrors the counters expected by the acceptance report.
type ClusterStats struct {
	AppendAttempts    int64 `json:"append_attempts"`
	AppendsCommitted  int64 `json:"appends_committed"`
	AppendDuplicates  int64 `json:"append_duplicates"`
	AppendFailures    int64 `json:"append_failures"`
	LogReads          int64 `json:"log_reads"`
	LogReadFailures   int64 `json:"log_read_failures"`
	ReplayApplied     int64 `json:"replay_applied"`
	ReplaySkipped     int64 `json:"replay_skipped"`
	ReplayDuplicateOp int64 `json:"replay_duplicate_op"`
	SnapshotApplied   int64 `json:"snapshot_applied"`
	SnapshotSkipped   int64 `json:"snapshot_skipped"`
	Repaired          int64 `json:"repaired"`
}

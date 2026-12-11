package registry

import (
	"errors"
	"hash/fnv"
	"sort"
	"sync"
	"sync/atomic"
)

// ErrFenced is returned when a cluster refuses writes after cutover fencing.
var ErrFenced = errors.New("registry: cluster fenced")

// Cluster is one coordination cluster: an append-only op log plus the
// materialized subscription table. All mutating entry points are idempotent
// by OpID and safe for concurrent use.
type Cluster struct {
	mu          sync.Mutex
	name        string
	log         []Record
	table       map[uint64]Row
	opIndex     map[uint64]uint64
	fenced      bool
	fencedFlag  atomic.Bool
	stats       ClusterStats
	statsMu     sync.Mutex
	appendFault func(opID uint64) bool
	readFault   func() bool
}

// NewCluster builds an empty cluster. Fault hooks may be nil.
func NewCluster(name string, appendFault func(uint64) bool, readFault func() bool) *Cluster {
	return &Cluster{
		name:        name,
		table:       make(map[uint64]Row),
		opIndex:     make(map[uint64]uint64),
		appendFault: appendFault,
		readFault:   readFault,
	}
}

func (c *Cluster) Name() string { return c.name }

// Fence blocks all further appends. Already durable data stays readable.
func (c *Cluster) Fence() {
	c.mu.Lock()
	c.fenced = true
	c.mu.Unlock()
	c.fencedFlag.Store(true)
}

func (c *Cluster) Fenced() bool {
	return c.fencedFlag.Load()
}

// Append commits one operation. A repeated OpID is a no-op that returns the
// original LSN, which makes client retries and cross-cluster duplicates
// collapse onto a single physical mutation.
func (c *Cluster) Append(opID uint64, kind OpKind, row Row) (uint64, error) {
	if c.fencedFlag.Load() {
		return 0, ErrFenced
	}
	c.statsMu.Lock()
	c.stats.AppendAttempts++
	c.statsMu.Unlock()
	if c.appendFault != nil && c.appendFault(opID) {
		c.statsMu.Lock()
		c.stats.AppendFailures++
		c.statsMu.Unlock()
		return 0, errors.New("registry: transient append failure")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fenced {
		return 0, ErrFenced
	}
	if lsn, ok := c.opIndex[opID]; ok {
		c.statsMu.Lock()
		c.stats.AppendDuplicates++
		c.statsMu.Unlock()
		return lsn, nil
	}
	lsn := uint64(len(c.log))
	rec := Record{LSN: lsn, OpID: opID, Kind: kind, Row: row, Revision: row.Revision}
	c.log = append(c.log, rec)
	c.opIndex[opID] = lsn
	c.applyLocked(rec)
	c.statsMu.Lock()
	c.stats.AppendsCommitted++
	c.statsMu.Unlock()
	return lsn, nil
}

// applyLocked materializes one record, rejecting stale revisions.
func (c *Cluster) applyLocked(rec Record) bool {
	cur, exists := c.table[rec.Row.ID]
	if exists && cur.Revision > rec.Revision {
		return false
	}
	row := rec.Row
	if rec.Kind == OpRevoke {
		row.Active = false
	} else {
		row.Active = true
	}
	c.table[rec.Row.ID] = row
	return true
}

// ApplyReplay is the target-side entry point for log replication. It honors
// both OpID dedup and revision ordering, reporting why a record was skipped.
func (c *Cluster) ApplyReplay(rec Record) (applied bool, duplicate bool, stale bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.opIndex[rec.OpID]; ok {
		c.statsMu.Lock()
		c.stats.ReplayDuplicateOp++
		c.stats.ReplaySkipped++
		c.statsMu.Unlock()
		return false, true, false
	}
	cur, exists := c.table[rec.Row.ID]
	if exists && cur.Revision > rec.Revision {
		c.statsMu.Lock()
		c.stats.ReplaySkipped++
		c.statsMu.Unlock()
		return false, false, true
	}
	rec.LSN = uint64(len(c.log))
	c.log = append(c.log, rec)
	c.opIndex[rec.OpID] = rec.LSN
	c.applyLocked(rec)
	c.statsMu.Lock()
	c.stats.ReplayApplied++
	c.statsMu.Unlock()
	return true, false, false
}

// ApplySnapshotRow installs one bulk-copied row, skipping rows already present
// at an equal or newer revision (re-entrant snapshot chunks).
func (c *Cluster) ApplySnapshotRow(row Row) (applied bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cur, exists := c.table[row.ID]
	if exists && cur.Revision >= row.Revision {
		c.statsMu.Lock()
		c.stats.SnapshotSkipped++
		c.statsMu.Unlock()
		return false
	}
	c.table[row.ID] = row
	c.statsMu.Lock()
	c.stats.SnapshotApplied++
	c.statsMu.Unlock()
	return true
}

// MarkRepaired accounts for a reconcile-driven repair row.
func (c *Cluster) MarkRepaired(n int64) {
	c.statsMu.Lock()
	c.stats.Repaired += n
	c.statsMu.Unlock()
}

// ReadLog returns records with LSN >= from, up to limit entries (0 = all).
func (c *Cluster) ReadLog(from, limit uint64) ([]Record, error) {
	c.statsMu.Lock()
	c.stats.LogReads++
	c.statsMu.Unlock()
	if c.readFault != nil && c.readFault() {
		c.statsMu.Lock()
		c.stats.LogReadFailures++
		c.statsMu.Unlock()
		return nil, errors.New("registry: transient log read failure")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if from > uint64(len(c.log)) {
		from = uint64(len(c.log))
	}
	out := c.log[from:]
	if limit > 0 && uint64(len(out)) > limit {
		out = out[:limit]
	}
	cp := make([]Record, len(out))
	copy(cp, out)
	return cp, nil
}

// LastLSN returns the current high-water mark of the log.
func (c *Cluster) LastLSN() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return uint64(len(c.log))
}

// SnapshotKeys returns active-or-not row IDs in ascending order so snapshot
// and reconcile scans are deterministic and chunkable.
func (c *Cluster) SnapshotKeys() []uint64 {
	c.mu.Lock()
	keys := make([]uint64, 0, len(c.table))
	for k := range c.table {
		keys = append(keys, k)
	}
	c.mu.Unlock()
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	return keys
}

// RowAt fetches one materialized row.
func (c *Cluster) RowAt(id uint64) (Row, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	row, ok := c.table[id]
	return row, ok
}

// TableSize reports the materialized row count (active and revoked).
func (c *Cluster) TableSize() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.table)
}

// Checksum fingerprints every active row. Per-row FNV-1a hashes are summed so
// the result is independent of map iteration order.
func (c *Cluster) Checksum() Checksum {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.checksumLocked()
}

func (c *Cluster) checksumLocked() Checksum {
	var sum Checksum
	for _, row := range c.table {
		if !row.Active {
			continue
		}
		sum.Count++
		sum.Hash += rowHash(row)
	}
	return sum
}

func rowHash(row Row) uint64 {
	h := fnv.New64a()
	var buf [21]byte
	putUint64(buf[0:], row.ID)
	putUint32(buf[8:], row.Topic)
	putUint64(buf[12:], row.Revision)
	if row.Active {
		buf[20] = 1
	}
	_, _ = h.Write(buf[:])
	return h.Sum64()
}

func putUint64(b []byte, v uint64) {
	for i := 0; i < 8; i++ {
		b[i] = byte(v >> (8 * i))
	}
}

func putUint32(b []byte, v uint32) {
	for i := 0; i < 4; i++ {
		b[i] = byte(v >> (8 * i))
	}
}

// Stats returns a copy of the cluster counters.
func (c *Cluster) Stats() ClusterStats {
	c.statsMu.Lock()
	defer c.statsMu.Unlock()
	return c.stats
}

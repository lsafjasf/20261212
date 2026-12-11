package registry

import (
	"fmt"
	"sync"
	"time"
)

// MigrationConfig controls chunking and parallelism of the copy pipeline.
type MigrationConfig struct {
	Subscriptions int `json:"Subscriptions"`
	Topics        int `json:"Topics"`
	ChunkRows     int `json:"ChunkRows"`
	Workers       int `json:"-"`
	BatchRows     int `json:"-"`
}

// SnapshotReport describes the bulk copy phase.
type SnapshotReport struct {
	BoundaryLSN    uint64  `json:"boundary_lsn"`
	IDCount        int     `json:"id_count"`
	Chunks         int     `json:"chunks"`
	RowsRead       int64   `json:"rows_read"`
	Applied        int64   `json:"applied"`
	Skipped        int64   `json:"skipped"`
	DurationMS     float64 `json:"duration_ms"`
	RateRowsPerSec float64 `json:"rate_rows_per_sec"`
}

// DrainReport describes one log-tailing pass.
type DrainReport struct {
	FromLSN       uint64  `json:"from_lsn"`
	PositionLSN   uint64  `json:"position_lsn"`
	Records       int64   `json:"records"`
	Applied       int64   `json:"applied"`
	DuplicateOp   int64   `json:"duplicate_op"`
	StaleRevision int64   `json:"stale_revision"`
	Batches       int64   `json:"batches"`
	DurationMS    float64 `json:"duration_ms"`
}

// ReconcileReport is the chunked verification before publication.
type ReconcileReport struct {
	SrcChecksum        Checksum `json:"src_checksum"`
	DstChecksumBefore  Checksum `json:"dst_checksum_before_repair"`
	DstChecksumAfter   Checksum `json:"dst_checksum_after_repair"`
	MatchedBefore      bool     `json:"matched_before"`
	MatchedAfterRepair bool     `json:"matched_after_repair"`
	MissingInTarget    int64    `json:"missing_in_target"`
	ExtraInTarget      int64    `json:"extra_in_target"`
	ContentDiff        int64    `json:"content_diff"`
	RepairedRows       int64    `json:"repaired_rows"`
	Chunks             int      `json:"chunks"`
}

// CutoverReport is the bounded critical section and its publication.
type CutoverReport struct {
	CutoverID   string          `json:"cutover_id"`
	CutEpoch    uint64          `json:"cut_epoch"`
	DurationMS  float64         `json:"duration_ms"`
	TerminalLSN uint64          `json:"terminal_lsn"`
	FinalDrain  DrainReport     `json:"final_drain"`
	Reconcile   ReconcileReport `json:"reconcile"`
	Published   bool            `json:"published"`
	Aborted     bool            `json:"aborted"`
	Reason      string          `json:"reason"`
	Route       Route           `json:"route"`
}

// MigrationReport is the full run artifact for the scale scenario.
type MigrationReport struct {
	Snapshot      SnapshotReport `json:"snapshot"`
	PreDrain      DrainReport    `json:"pre_drain"`
	Cutover       CutoverReport  `json:"cutover"`
	CapacityModel CapacityModel  `json:"capacity_model"`
}

// Migrator drives snapshot, tailing, cutover and reconciliation.
type Migrator struct {
	src *Cluster
	dst *Cluster
	cfg MigrationConfig
	pos uint64
}

func NewMigrator(src, dst *Cluster, cfg MigrationConfig) *Migrator {
	if cfg.ChunkRows <= 0 {
		cfg.ChunkRows = 4096
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 8
	}
	if cfg.BatchRows <= 0 {
		cfg.BatchRows = 1000
	}
	return &Migrator{src: src, dst: dst, cfg: cfg}
}

// Snapshot bulk-copies the source table in parallel chunks. The boundary LSN
// pins the consistency point; later mutations arrive through log drains.
func (m *Migrator) Snapshot() SnapshotReport {
	start := time.Now()
	boundary := m.src.LastLSN()
	keys := m.src.SnapshotKeys()
	chunks := (len(keys) + m.cfg.ChunkRows - 1) / m.cfg.ChunkRows

	type chunkStat struct{ applied, skipped int64 }
	statCh := make(chan chunkStat, chunks)
	var wg sync.WaitGroup
	sem := make(chan struct{}, m.cfg.Workers)
	for i := 0; i < chunks; i++ {
		lo := i * m.cfg.ChunkRows
		hi := lo + m.cfg.ChunkRows
		if hi > len(keys) {
			hi = len(keys)
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(lo, hi int) {
			defer wg.Done()
			defer func() { <-sem }()
			var st chunkStat
			for _, id := range keys[lo:hi] {
				row, ok := m.src.RowAt(id)
				if !ok {
					continue
				}
				if m.dst.ApplySnapshotRow(row) {
					st.applied++
				} else {
					st.skipped++
				}
			}
			statCh <- st
		}(lo, hi)
	}
	wg.Wait()
	close(statCh)

	var applied, skipped int64
	for st := range statCh {
		applied += st.applied
		skipped += st.skipped
	}
	m.pos = boundary
	elapsed := time.Since(start).Seconds()
	rate := 0.0
	if elapsed > 0 {
		rate = float64(applied+skipped) / elapsed
	}
	return SnapshotReport{
		BoundaryLSN:    boundary,
		IDCount:        len(keys),
		Chunks:         chunks,
		RowsRead:       int64(len(keys)),
		Applied:        applied,
		Skipped:        skipped,
		DurationMS:     elapsed * 1000,
		RateRowsPerSec: rate,
	}
}

// Drain tails the source log from the current position toward targetLSN.
// A zero target means drain until no records remain. Read failures retry.
func (m *Migrator) Drain(targetLSN uint64) DrainReport {
	start := time.Now()
	from := m.pos
	rep := DrainReport{FromLSN: from}
	for {
		recs, err := m.src.ReadLog(m.pos, uint64(m.cfg.BatchRows))
		if err != nil {
			continue
		}
		if len(recs) == 0 {
			break
		}
		rep.Batches++
		for _, rec := range recs {
			applied, dup, stale := m.dst.ApplyReplay(rec)
			rep.Records++
			switch {
			case applied:
				rep.Applied++
			case dup:
				rep.DuplicateOp++
			case stale:
				rep.StaleRevision++
			}
			m.pos = rec.LSN + 1
		}
		if targetLSN > 0 && m.pos >= targetLSN {
			break
		}
		if len(recs) < m.cfg.BatchRows && targetLSN == 0 {
			break
		}
	}
	rep.PositionLSN = m.pos
	rep.DurationMS = time.Since(start).Seconds() * 1000
	return rep
}

// Reconcile verifies source/target equivalence and repairs divergence.
func (m *Migrator) Reconcile() ReconcileReport {
	srcKeys := m.src.SnapshotKeys()
	rep := ReconcileReport{
		SrcChecksum: m.src.Checksum(),
		Chunks:      (len(srcKeys) + m.cfg.ChunkRows - 1) / m.cfg.ChunkRows,
	}
	rep.DstChecksumBefore = m.dst.Checksum()
	rep.MatchedBefore = rep.SrcChecksum == rep.DstChecksumBefore

	if !rep.MatchedBefore {
		for _, id := range srcKeys {
			srcRow, _ := m.src.RowAt(id)
			dstRow, ok := m.dst.RowAt(id)
			switch {
			case !ok:
				rep.MissingInTarget++
			case dstRow != srcRow:
				rep.ContentDiff++
			}
			if !ok || dstRow != srcRow {
				if m.dst.ApplySnapshotRow(srcRow) {
					rep.RepairedRows++
				}
			}
		}
		srcSet := make(map[uint64]struct{}, len(srcKeys))
		for _, id := range srcKeys {
			srcSet[id] = struct{}{}
		}
		for _, id := range m.dst.SnapshotKeys() {
			if _, ok := srcSet[id]; !ok {
				rep.ExtraInTarget++
			}
		}
		m.dst.MarkRepaired(rep.RepairedRows)
	}
	rep.DstChecksumAfter = m.dst.Checksum()
	rep.MatchedAfterRepair = rep.SrcChecksum == rep.DstChecksumAfter
	return rep
}

// Cutover runs the fenced critical section and publishes the new route only
// when reconciliation proves zero loss and zero duplication.
func (m *Migrator) Cutover(router *Router) CutoverReport {
	start := time.Now()
	rep := CutoverReport{
		CutoverID: fmt.Sprintf("cut-%d", time.Now().UnixNano()),
		Route:     router.Current(),
	}
	m.src.Fence()
	rep.TerminalLSN = m.src.LastLSN()
	rep.FinalDrain = m.Drain(rep.TerminalLSN)
	rep.Reconcile = m.Reconcile()

	if !rep.Reconcile.MatchedAfterRepair {
		rep.Aborted = true
		rep.Reason = "reconcile mismatch after repair"
		rep.DurationMS = time.Since(start).Seconds() * 1000
		return rep
	}
	rep.Route = router.Commit(EndpointNew)
	rep.CutEpoch = rep.Route.Epoch
	rep.Published = true
	rep.DurationMS = time.Since(start).Seconds() * 1000
	return rep
}

package main

import (
	"sync"
	"sync/atomic"
	"time"

	reg "github.com/lsafjasf/20261212/subregistry/internal/registry"
)

// ChaosBlock mirrors the chaos section of the acceptance artifact.
type ChaosBlock struct {
	Cutover             reg.CutoverReport  `json:"cutover"`
	Events              int                `json:"events"`
	UniqueOps           int                `json:"unique_ops"`
	SubmissionAttempts  int64              `json:"submission_attempts"`
	FailedSubmissions   int64              `json:"failed_submissions"`
	OldLogRecords       int                `json:"old_log_records"`
	NewLogRecords       int                `json:"new_log_records"`
	CrossClusterDupes   int                `json:"cross_cluster_duplicates"`
	OpIDsExactlyOnce    bool               `json:"op_ids_applied_exactly_once"`
	FinalTableMatches   bool               `json:"final_table_matches_oracle"`
	ReconcileClean      bool               `json:"reconcile_clean_no_repair"`
	Delivery            reg.DeliveryReport `json:"delivery"`
	DuplicatesExercised bool               `json:"duplicates_exercised"`
	WallMS              float64            `json:"wall_ms"`
	OracleCount         int                `json:"oracle_count"`
	FinalTargetChecksum reg.Checksum       `json:"final_target_checksum"`
	OracleChecksum      reg.Checksum       `json:"oracle_checksum"`
	SrcStats            reg.ClusterStats   `json:"src_stats"`
	DstStats            reg.ClusterStats   `json:"dst_stats"`
}

type chaosFaults struct {
	appendCount int64
	readCount   int64
	mu          sync.Mutex
	owner       *reg.Cluster
	armed       atomic.Bool
}

func (f *chaosFaults) appendFault(_ uint64) bool {
	if f.owner != nil && f.owner.Fenced() {
		return false
	}
	if !f.armed.Load() {
		return false
	}
	f.mu.Lock()
	n := f.appendCount
	f.appendCount++
	f.mu.Unlock()
	return n%151 == 47
}

func (f *chaosFaults) readFault() bool {
	if !f.armed.Load() {
		return false
	}
	f.mu.Lock()
	n := f.readCount
	f.readCount++
	f.mu.Unlock()
	return n%29 == 11
}

func runChaos(cfg Config) ChaosBlock {
	start := time.Now()
	faults := &chaosFaults{}
	src := reg.NewCluster("old", faults.appendFault, faults.readFault)
	dst := reg.NewCluster("new", nil, nil)
	faults.owner = src
	router := reg.NewRouter()
	oracle := reg.NewOracle()

	const seedRows = 12000
	seedCluster(src, seedRows, cfg.Topics)
	keys := src.SnapshotKeys()
	for _, id := range keys {
		row, _ := src.RowAt(id)
		oracle.Seed(row)
	}

	ops := make([]reg.SubOp, cfg.ChaosOps)
	for i := 0; i < cfg.ChaosOps; i++ {
		id := uint64((i*7919 + 13) % seedRows)
		rev := uint64(2 + i)
		kind := reg.OpRegister
		if i%3 == 0 {
			kind = reg.OpRevoke
		}
		ops[i] = reg.SubOp{
			OpID: uint64(1_000_000 + i),
			Kind: kind,
			Row:  reg.Row{ID: id, Topic: uint32(id % uint64(cfg.Topics)), Revision: rev, Active: kind == reg.OpRegister},
		}
	}

	mcfg := reg.MigrationConfig{
		Subscriptions: seedRows,
		Topics:        cfg.Topics,
		ChunkRows:     cfg.ChunkRows,
		Workers:       cfg.Workers,
		BatchRows:     cfg.BatchRows,
	}
	mg := reg.NewMigrator(src, dst, mcfg)
	mg.Snapshot()
	// Faults only exist during live migration; the bulk copy sees a clean path.
	faults.armed.Store(true)

	var (
		wg          sync.WaitGroup
		crossDupes  atomic.Int64
		committed   atomic.Int64
		opCh        = make(chan reg.SubOp, 1024)
		writerCount = 8
	)

	// Writers run throughout the migration, retrying transient failures and
	// re-routing once the cutover epoch publishes.
	for w := 0; w < writerCount; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for op := range opCh {
				submitWriterOp(src, dst, router, op, &crossDupes, &committed)
			}
		}()
	}

	// Feeder hands out each logical op exactly once; each op may still be
	// retried or duplicated across clusters by the writer.
	go func() {
		pace := time.NewTicker(5 * time.Microsecond)
		defer pace.Stop()
		for _, op := range ops {
			<-pace.C
			opCh <- op
		}
		close(opCh)
	}()

	// Let the write path accumulate records on the old cluster before the
	// migration catches up, so some operations straddle the cutover epoch.
	time.Sleep(10 * time.Millisecond)
	mg.Drain(0)

	// Delivery traffic is independent of the registry path; duplicate
	// (event, subscription) pairs are generated deliberately.
	delivery := reg.NewDeliveryTracker(deliveryFault)
	var dwg sync.WaitGroup
	dwg.Add(1)
	go func() {
		defer dwg.Done()
		runDelivery(delivery, cfg.ChaosEvents, seedRows)
	}()

	// Cutover fences the old cluster and publishes the new epoch.
	cut := mg.Cutover(router)

	// Wait for every logical op to land exactly once.
	wg.Wait()

	// Post-cutover tail guarantees every committed op is replicated.
	mg.Drain(0)

	for _, op := range ops {
		oracle.Apply(op)
	}
	dwg.Wait()

	return assembleChaos(src, dst, cfg, ops, cut, oracle, delivery, start,
		0, int(crossDupes.Load()), int(committed.Load()))
}

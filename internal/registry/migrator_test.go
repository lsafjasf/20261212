package registry

import (
	"sync"
	"testing"
	"time"
)

func seedN(t *testing.T, c *Cluster, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		row := Row{ID: uint64(i), Topic: uint32(i % 10), Revision: 1, Active: true}
		if _, err := c.Append(uint64(i+1), OpRegister, row); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
}

func TestSnapshotAndReconcileExact(t *testing.T) {
	src := NewCluster("old", nil, nil)
	dst := NewCluster("new", nil, nil)
	seedN(t, src, 5000)

	mg := NewMigrator(src, dst, MigrationConfig{ChunkRows: 512, Workers: 4, BatchRows: 256})
	snap := mg.Snapshot()
	if snap.Applied != 5000 || snap.Chunks != 10 {
		t.Fatalf("snapshot report wrong: %+v", snap)
	}
	rep := mg.Reconcile()
	if !rep.MatchedBefore || rep.RepairedRows != 0 {
		t.Fatalf("reconcile not clean: %+v", rep)
	}
}

func TestCutoverDrainsConcurrentWrites(t *testing.T) {
	src := NewCluster("old", nil, nil)
	dst := NewCluster("new", nil, nil)
	router := NewRouter()
	seedN(t, src, 2000)

	mg := NewMigrator(src, dst, MigrationConfig{ChunkRows: 256, Workers: 4, BatchRows: 128})
	mg.Snapshot()

	// Writers mutate the source after the snapshot boundary.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			opID := uint64(100_000 + worker*1000)
			for {
				select {
				case <-stop:
					return
				default:
					id := opID
					opID++
					if id >= 100_000+uint64((worker+1)*1000) {
						return
					}
					row := Row{ID: id % 2000, Revision: id, Active: id%2 == 0}
					_, _ = src.Append(id, OpRegister, row)
					time.Sleep(time.Microsecond)
				}
			}
		}(w)
	}

	mg.Drain(0)
	cut := mg.Cutover(router)
	close(stop)
	wg.Wait()

	if !cut.Published || cut.Aborted {
		t.Fatalf("cutover not published: %+v", cut)
	}
	if cut.DurationMS > 10000 {
		t.Fatalf("cutover too slow: %.1fms", cut.DurationMS)
	}
	if router.Current().Endpoint != EndpointNew {
		t.Fatalf("route not switched: %+v", router.Current())
	}
	if src.Checksum() != dst.Checksum() {
		t.Fatalf("post-cutover checksums differ")
	}
}

func TestReplayDedupAcrossClusters(t *testing.T) {
	src := NewCluster("old", nil, nil)
	dst := NewCluster("new", nil, nil)
	row := Row{ID: 1, Revision: 1, Active: true}
	_, _ = src.Append(77, OpRegister, row)
	_, _ = dst.Append(77, OpRegister, row) // same op delivered to both

	recs, err := src.ReadLog(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	applied, dup, stale := dst.ApplyReplay(recs[0])
	if applied || !dup || stale {
		t.Fatalf("cross-cluster duplicate not suppressed: applied=%v dup=%v stale=%v", applied, dup, stale)
	}
	if dst.TableSize() != 1 {
		t.Fatalf("duplicate op materialized twice: %d", dst.TableSize())
	}
}

func TestReconcileRepairsMissingRow(t *testing.T) {
	src := NewCluster("old", nil, nil)
	dst := NewCluster("new", nil, nil)
	seedN(t, src, 1000)
	seedN(t, dst, 999) // dst missing ID 999

	mg := NewMigrator(src, dst, MigrationConfig{ChunkRows: 256, Workers: 2, BatchRows: 128})
	rep := mg.Reconcile()
	if rep.MatchedBefore {
		t.Fatalf("divergence not detected")
	}
	if !rep.MatchedAfterRepair || rep.RepairedRows != 1 || rep.MissingInTarget != 1 {
		t.Fatalf("repair failed: %+v", rep)
	}
}

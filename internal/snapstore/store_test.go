package snapstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testStore(t *testing.T) *Store {
	t.Helper()
	cfg := DefaultConfig(t.TempDir())
	cfg.SyncWrites = false
	cfg.DisableAutoReclaim = true
	store, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestSnapshotIsolationAndRetire(t *testing.T) {
	store := testStore(t)
	if err := store.Put("a", []byte("old")); err != nil {
		t.Fatal(err)
	}
	snap, err := store.CreateSnapshot("s1", 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put("a", []byte("new")); err != nil {
		t.Fatal(err)
	}
	if got, err := snap.Get("a"); err != nil || string(got) != "old" {
		t.Fatalf("snapshot read = %q, %v", got, err)
	}
	if got, err := store.Get("a"); err != nil || string(got) != "new" {
		t.Fatalf("active read = %q, %v", got, err)
	}
	if err := store.Retire("s1", "manual"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Acquire("s1"); !errors.Is(err, ErrSnapshotRetired) {
		t.Fatalf("retired acquire err = %v", err)
	}
	stats, err := store.ReclaimAll(context.Background(), ReclaimOptions{IncludeOrphans: true})
	if err != nil {
		t.Fatal(err)
	}
	if stats.CandidateCount != 1 || stats.ReturnRatio != 1 {
		t.Fatalf("unexpected reclaim stats: %+v", stats)
	}
	if got, err := store.Get("a"); err != nil || string(got) != "new" {
		t.Fatalf("active read after reclaim = %q, %v", got, err)
	}
}

func TestObserverDefersReclaim(t *testing.T) {
	store := testStore(t)
	if _, err := store.CreateSnapshotWithOverlay("s1", 0, map[string][]byte{
		"observe": []byte("long read"),
	}); err != nil {
		t.Fatal(err)
	}
	handle, err := store.Acquire("s1")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Retire("s1", "manual"); err != nil {
		t.Fatal(err)
	}
	stats, err := store.ReclaimAll(context.Background(), ReclaimOptions{ObserverTimeout: 30 * time.Millisecond})
	if !errors.Is(err, ErrObserverTimeout) {
		t.Fatalf("reclaim err = %v, stats=%+v", err, stats)
	}
	if stats.SkippedCount != 1 || stats.ReclaimedBytes != 0 {
		t.Fatalf("unexpected skipped stats: %+v", stats)
	}
	if got, err := handle.Get("observe"); err != nil || string(got) != "long read" {
		t.Fatalf("observer read = %q, %v", got, err)
	}
	if err := handle.Close(); err != nil {
		t.Fatal(err)
	}
	stats, err = store.ReclaimAll(context.Background(), ReclaimOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if stats.ReclaimedBytes != int64(len("long read")) {
		t.Fatalf("reclaimed = %d, stats=%+v", stats.ReclaimedBytes, stats)
	}
}

func TestObserversAreIndependent(t *testing.T) {
	store := testStore(t)
	if _, err := store.CreateSnapshotWithOverlay("s1", 0, map[string][]byte{
		"key": []byte("value"),
	}); err != nil {
		t.Fatal(err)
	}
	first, err := store.Acquire("s1")
	if err != nil {
		t.Fatal(err)
	}
	second, err := store.Acquire("s1")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Retire("s1", "manual"); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := second.Get("key"); err != nil || string(got) != "value" {
		t.Fatalf("second observer read = %q, %v", got, err)
	}
	if got, err := store.ReclaimAll(context.Background(), ReclaimOptions{ObserverTimeout: 20 * time.Millisecond}); !errors.Is(err, ErrObserverTimeout) {
		t.Fatalf("reclaim with live observer err=%v stats=%+v", err, got)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ReclaimAll(context.Background(), ReclaimOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestExpiredSnapshotDoesNotResurrect(t *testing.T) {
	root := t.TempDir()
	cfg := DefaultConfig(root)
	cfg.SyncWrites = false
	cfg.DisableAutoReclaim = true
	store, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put("active", []byte("keep")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateSnapshotWithOverlay("expired", 20*time.Millisecond, map[string][]byte{
		"probe": []byte("remove me"),
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(40 * time.Millisecond)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	active, retired := store.HasSnapshot("expired")
	if active || !retired {
		t.Fatalf("expired snapshot after restart active=%v retired=%v", active, retired)
	}
	if _, err := store.Acquire("expired"); !errors.Is(err, ErrSnapshotRetired) {
		t.Fatalf("acquire resurrected snapshot: %v", err)
	}
	stats, err := store.ReclaimAll(context.Background(), ReclaimOptions{IncludeOrphans: true})
	if err != nil {
		t.Fatal(err)
	}
	if stats.ReclaimedBytes != int64(len("remove me")) {
		t.Fatalf("probe reclaim stats = %+v", stats)
	}
	if got, err := store.Get("active"); err != nil || string(got) != "keep" {
		t.Fatalf("active data lost: %q, %v", got, err)
	}
}

func TestSharedBlockSurvivesSnapshotRetire(t *testing.T) {
	store := testStore(t)
	payload := []byte("shared payload")
	if err := store.Put("active", payload); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateSnapshotWithOverlay("s1", 0, map[string][]byte{
		"alias": payload,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Retire("s1", "manual"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ReclaimAll(context.Background(), ReclaimOptions{IncludeOrphans: true}); err != nil {
		t.Fatal(err)
	}
	if got, err := store.Get("active"); err != nil || string(got) != string(payload) {
		t.Fatalf("shared active data lost: %q, %v", got, err)
	}
}

func TestTruncatedCatalogTailIsRecovered(t *testing.T) {
	root := t.TempDir()
	cfg := DefaultConfig(root)
	cfg.SyncWrites = false
	cfg.DisableAutoReclaim = true
	store, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put("persisted", []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, DefaultCatalogFile)
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte{0x10, 0x00, 0x00}); err != nil {
		t.Fatal(err)
	}
	_ = file.Close()
	store, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if got, err := store.Get("persisted"); err != nil || string(got) != "value" {
		t.Fatalf("read after tail recovery = %q, %v", got, err)
	}
}

func TestRecoveryIgnoresReclaimedHistoricalPuts(t *testing.T) {
	root := t.TempDir()
	cfg := DefaultConfig(root)
	cfg.SyncWrites = false
	cfg.DisableAutoReclaim = true
	store, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put("temporary", []byte("history")); err != nil {
		t.Fatal(err)
	}
	if err := store.Delete("temporary"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ReclaimAll(context.Background(), ReclaimOptions{IncludeOrphans: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(cfg)
	if err != nil {
		t.Fatalf("reopen after historical put was reclaimed: %v", err)
	}
	defer store.Close()
	if _, err := store.Get("temporary"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("deleted key resurrected: %v", err)
	}
}

func TestConcurrentPointReadsDuringReclaim(t *testing.T) {
	store := testStore(t)
	expected := make(map[string]string)
	for i := 0; i < 8; i++ {
		key := fmt.Sprintf("active-%d", i)
		value := fmt.Sprintf("active-value-%d", i)
		expected[key] = value
		if err := store.Put(key, []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 120; i++ {
		id := fmt.Sprintf("snap-%03d", i)
		overlay := map[string][]byte{"unique": []byte(fmt.Sprintf("unique-%03d", i))}
		if _, err := store.CreateSnapshotWithOverlay(id, 0, overlay); err != nil {
			t.Fatal(err)
		}
		if err := store.Retire(id, "manual"); err != nil {
			t.Fatal(err)
		}
	}
	var stop atomic.Bool
	var wg sync.WaitGroup
	var readErrors atomic.Int64
	for worker := 0; worker < 4; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				for key, want := range expected {
					value, err := store.Get(key)
					if err != nil || string(value) != want {
						readErrors.Add(1)
					}
				}
			}
		}()
	}
	stats, err := store.ReclaimAll(context.Background(), ReclaimOptions{BatchDelay: time.Millisecond})
	if err != nil {
		stop.Store(true)
		wg.Wait()
		t.Fatal(err)
	}
	stop.Store(true)
	wg.Wait()
	if readErrors.Load() != 0 {
		t.Fatalf("read errors during cleanup: %d", readErrors.Load())
	}
	if stats.ReturnRatio < 0.95 {
		t.Fatalf("reclaim ratio = %.4f", stats.ReturnRatio)
	}
	for key, want := range expected {
		if value, err := store.Get(key); err != nil || string(value) != want {
			t.Fatalf("active key %s = %q, %v", key, value, err)
		}
	}
}

func TestBackgroundReclaimerConverges(t *testing.T) {
	root := t.TempDir()
	cfg := DefaultConfig(root)
	cfg.SyncWrites = false
	cfg.ReclaimBatchDelay = time.Millisecond
	store, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.Put("active", []byte("keep")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateSnapshotWithOverlay("s1", 0, map[string][]byte{
		"temporary": []byte("remove"),
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Retire("s1", "manual"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		stats, err := store.Stats()
		if err != nil {
			t.Fatal(err)
		}
		if stats.RetiredSnapshotIDs == 0 && stats.BlockFiles == 1 {
			if got, err := store.Get("active"); err != nil || string(got) != "keep" {
				t.Fatalf("active data after background reclaim: %q, %v", got, err)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	stats, _ := store.Stats()
	t.Fatalf("background reclaim did not converge: %+v", stats)
}

func TestConsecutiveRetirementsReturnUniqueBlocks(t *testing.T) {
	store := testStore(t)
	const activeKeys = 32
	const snapshots = 120
	for i := 0; i < activeKeys; i++ {
		if err := store.Put(fmt.Sprintf("stable-%02d", i), []byte(fmt.Sprintf("stable-value-%02d", i))); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < snapshots; i++ {
		batch := make(map[string][]byte, 4)
		ids := make([]string, 0, 4)
		for block := 0; block < 4; block++ {
			key := fmt.Sprintf("snap-%03d-block-%d", i, block)
			batch[key] = []byte(fmt.Sprintf("payload-%03d-%d", i, block))
			ids = append(ids, key)
		}
		if err := store.PutBatch(batch); err != nil {
			t.Fatal(err)
		}
		if _, err := store.CreateSnapshot(fmt.Sprintf("snap-%03d", i), 0); err != nil {
			t.Fatal(err)
		}
		if err := store.DeleteBatch(ids); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < snapshots; i++ {
		if err := store.Retire(fmt.Sprintf("snap-%03d", i), "manual"); err != nil {
			t.Fatal(err)
		}
	}
	stats, err := store.ReclaimAll(context.Background(), ReclaimOptions{IncludeOrphans: true, BatchDelay: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if stats.ReturnRatio < 0.95 {
		t.Fatalf("reclaim ratio %.4f, stats=%+v", stats.ReturnRatio, stats)
	}
	if stats.CandidateCount != snapshots*4 {
		t.Fatalf("candidate blocks = %d, want %d", stats.CandidateCount, snapshots*4)
	}
	for i := 0; i < activeKeys; i++ {
		key := fmt.Sprintf("stable-%02d", i)
		want := fmt.Sprintf("stable-value-%02d", i)
		if got, err := store.Get(key); err != nil || string(got) != want {
			t.Fatalf("active key %s = %q, %v", key, got, err)
		}
	}
	storeStats, err := store.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if storeStats.BlockFiles != activeKeys || storeStats.RetiredSnapshotIDs != 0 {
		t.Fatalf("final stats = %+v", storeStats)
	}
}

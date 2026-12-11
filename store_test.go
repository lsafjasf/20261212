package stagedlsm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"
)

func testOptions() Options {
	return Options{
		DisableFSync:       true,
		CheckpointWALBytes: 1 << 30,
		RecoveryBatchBytes: 64 << 10,
		MaxRecoveryMemory:  64 << 20,
	}
}

func openReady(t *testing.T, dir string, opts Options) *Store {
	t.Helper()
	store, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	if err := store.WaitForRecovery(ctx); err != nil {
		t.Fatalf("WaitForRecovery: %v", err)
	}
	return store
}

func mustPut(t *testing.T, store *Store, key, value string) uint64 {
	t.Helper()
	seq, err := store.Put(context.Background(), key, []byte(value))
	if err != nil {
		t.Fatalf("Put(%q): %v", key, err)
	}
	return seq
}

func forceCheckpoint(t *testing.T, store *Store) {
	t.Helper()
	store.writeMu.Lock()
	err := store.checkpointLocked()
	store.writeMu.Unlock()
	if err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
}

func crashStore(t *testing.T, store *Store) {
	t.Helper()
	store.writeMu.Lock()
	if store.wal != nil {
		if err := store.wal.Sync(); err != nil {
			t.Fatalf("sync WAL: %v", err)
		}
		if err := store.wal.Close(); err != nil {
			t.Fatalf("close WAL: %v", err)
		}
		store.wal = nil
	}
	store.closed.Store(true)
	store.writeMu.Unlock()
}

func TestStagedWatermarksAndFrontierFencing(t *testing.T) {
	dir := t.TempDir()
	store := openReady(t, dir, testOptions())
	mustPut(t, store, "old", "checkpoint")
	mustPut(t, store, "k", "old")
	forceCheckpoint(t, store)
	mustPut(t, store, "k", "new")
	mustPut(t, store, "tail", "unverified")
	crashStore(t, store)

	first := make(chan RecoveryProgress, 1)
	resume := make(chan struct{})
	var once sync.Once
	opts := testOptions()
	opts.RecoveryBatchBytes = 1
	opts.RecoveryBatchEntries = 1
	opts.PromotionDelay = 20 * time.Millisecond
	opts.OnRecoveryProgress = func(progress RecoveryProgress) {
		once.Do(func() {
			first <- progress
			<-resume
		})
	}

	reopened, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()

	var paused RecoveryProgress
	select {
	case paused = <-first:
	case <-time.After(5 * time.Second):
		t.Fatal("recovery did not publish first batch")
	}
	status := reopened.Status()
	if status.Mode != ModeReadOnlyBypass {
		t.Fatalf("mode = %s, want read-only-bypass", status.Mode)
	}
	if status.CheckpointSeq != 2 || status.WritableSeq != 2 {
		t.Fatalf("checkpoint/writable = %d/%d, want 2/2",
			status.CheckpointSeq, status.WritableSeq)
	}
	if status.ReadableSeq != 3 {
		t.Fatalf("readable = %d, want first suffix batch at 3", status.ReadableSeq)
	}
	if status.ReadableSeq <= status.WritableSeq {
		t.Fatalf("expected readable frontier ahead of writable: %+v", status)
	}
	if paused.ReadableSeq != status.ReadableSeq || paused.Completed {
		t.Fatalf("unexpected pause progress: %+v", paused)
	}
	from, hasSuffix := status.Suffix()
	if !hasSuffix || from != 4 {
		t.Fatalf("suffix = (%d, ok=%v), want from 4", from, hasSuffix)
	}

	value, err := reopened.Get(context.Background(), "k", ReadOptions{})
	if err != nil || string(value) != "new" {
		t.Fatalf("verified read = %q, %v; want new", value, err)
	}
	value, err = reopened.Get(context.Background(), "k", ReadOptions{MaxSeq: 2})
	if err != nil || string(value) != "old" {
		t.Fatalf("checkpoint-prefix read = %q, %v; want old", value, err)
	}
	if _, err := reopened.Get(context.Background(), "tail", ReadOptions{}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("read of unverified tail = %v, want ErrNotFound", err)
	}
	if _, err := reopened.Get(context.Background(), "k", ReadOptions{MaxSeq: 4}); !errors.Is(err, ErrNotReadable) {
		t.Fatalf("cross-frontier read = %v, want ErrNotReadable", err)
	}
	if _, err := reopened.Put(context.Background(), "blocked", []byte("x")); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("write during recovery = %v, want ErrReadOnly", err)
	}

	close(resume)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	if err := reopened.WaitForRecovery(ctx); err != nil {
		t.Fatalf("WaitForRecovery: %v", err)
	}
	status = reopened.Status()
	if status.Mode != ModeReadWrite || !status.CanWrite() {
		t.Fatalf("final status not writable: %+v", status)
	}
	if status.ReadableSeq != 4 || status.WritableSeq != 4 {
		t.Fatalf("final frontiers = %d/%d, want 4/4",
			status.ReadableSeq, status.WritableSeq)
	}
	if status.LevelSkew < 0 || status.LevelSkew > 3*time.Second {
		t.Fatalf("level skew = %s, want [0, 3s]", status.LevelSkew)
	}
	t.Logf("promotion skew=%s", status.LevelSkew)
	value, err = reopened.Get(context.Background(), "tail", ReadOptions{})
	if err != nil || string(value) != "unverified" {
		t.Fatalf("post-recovery read = %q, %v", value, err)
	}
	if _, err := reopened.Put(context.Background(), "after", []byte("ok")); err != nil {
		t.Fatalf("write after recovery: %v", err)
	}
}

func TestAbnormalRestartRecoveryUnderTwelveSeconds(t *testing.T) {
	dir := t.TempDir()
	store := openReady(t, dir, testOptions())
	const records = 20000
	value := make([]byte, 256)
	for i := 0; i < records; i++ {
		key := fmt.Sprintf("key-%06d", i)
		if _, err := store.Put(context.Background(), key, value); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	crashStore(t, store)

	started := time.Now()
	opts := testOptions()
	reopened := openReady(t, dir, opts)
	elapsed := time.Since(started)
	if elapsed > 12*time.Second {
		t.Fatalf("restart recovery took %s, want <= 12s", elapsed)
	}
	status := reopened.Status()
	if status.ReadableSeq != records || status.WritableSeq != records {
		t.Fatalf("recovered frontiers = %d/%d, want %d",
			status.ReadableSeq, status.WritableSeq, records)
	}
	if status.MemoryBytes > DefaultRecoveryMemory {
		t.Fatalf("recovery memory = %d, want <= %d", status.MemoryBytes, DefaultRecoveryMemory)
	}
	t.Logf("abnormal restart=%s memory=%d bytes", elapsed, status.MemoryBytes)
	value, err := reopened.Get(context.Background(), "key-019999", ReadOptions{})
	if err != nil || len(value) != 256 {
		t.Fatalf("last key after restart: len=%d err=%v", len(value), err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestCheckpointAndTombstoneSurviveRestart(t *testing.T) {
	dir := t.TempDir()
	store := openReady(t, dir, testOptions())
	mustPut(t, store, "keep", "value")
	mustPut(t, store, "gone", "value")
	if _, err := store.Delete(context.Background(), "gone"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened := openReady(t, dir, testOptions())
	defer reopened.Close()
	value, err := reopened.Get(context.Background(), "keep", ReadOptions{})
	if err != nil || string(value) != "value" {
		t.Fatalf("keep = %q, %v", value, err)
	}
	if _, err := reopened.Get(context.Background(), "gone", ReadOptions{}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("tombstone read = %v, want ErrNotFound", err)
	}
	if _, err := os.Stat(store.checkpointPath); err != nil {
		t.Fatalf("checkpoint missing: %v", err)
	}
}

func TestPromotionDelayIsHardCappedAtThreeSeconds(t *testing.T) {
	opts := Options{PromotionDelay: 10 * time.Second}.withDefaults()
	if opts.PromotionDelay != 3*time.Second {
		t.Fatalf("PromotionDelay = %s, want 3s", opts.PromotionDelay)
	}
}

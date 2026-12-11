package stagedlsm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
)

func TestAutoCheckpointBoundsRestartReplay(t *testing.T) {
	dir := t.TempDir()
	opts := testOptions()
	opts.CheckpointWALBytes = 4 << 10
	store := openReady(t, dir, opts)
	value := make([]byte, 128)
	const records = 2000
	for i := 0; i < records; i++ {
		if _, err := store.Put(context.Background(), fmt.Sprintf("key-%05d", i), value); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	crashStore(t, store)

	reopened := openReady(t, dir, opts)
	defer reopened.Close()
	status := reopened.Status()
	if status.CheckpointSeq < records-200 {
		t.Fatalf("checkpoint seq = %d, replay suffix was not bounded", status.CheckpointSeq)
	}
	if status.RecoveredRecords > 200 {
		t.Fatalf("restart replayed %d records, want a bounded suffix", status.RecoveredRecords)
	}
	t.Logf("checkpoint seq=%d replayed=%d records", status.CheckpointSeq, status.RecoveredRecords)
}

func TestPartialWALTailIsDiscardedButValidPrefixSurvives(t *testing.T) {
	dir := t.TempDir()
	store := openReady(t, dir, testOptions())
	for i := 0; i < 100; i++ {
		mustPut(t, store, fmt.Sprintf("key-%03d", i), "value")
	}
	crashStore(t, store)
	wal, err := os.OpenFile(store.walPath, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open WAL: %v", err)
	}
	if _, err := wal.Write([]byte{9, 8, 7, 6, 5}); err != nil {
		t.Fatalf("append torn tail: %v", err)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("close WAL: %v", err)
	}

	reopened := openReady(t, dir, testOptions())
	defer reopened.Close()
	status := reopened.Status()
	if status.Mode != ModeReadWrite || status.DiscardedTail != 5 {
		t.Fatalf("torn tail status: mode=%s discarded=%d", status.Mode, status.DiscardedTail)
	}
	if _, err := reopened.Get(context.Background(), "key-099", ReadOptions{}); err != nil {
		t.Fatalf("valid prefix lost: %v", err)
	}
}

func TestClosedStoreRejectsOperations(t *testing.T) {
	dir := t.TempDir()
	store := openReady(t, dir, testOptions())
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := store.Get(context.Background(), "missing", ReadOptions{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get after Close = %v, want ErrClosed", err)
	}
	if _, err := store.Put(context.Background(), "key", []byte("value")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Put after Close = %v, want ErrClosed", err)
	}
}

func TestDurableModePersistsAfterCleanClose(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		RecoveryBatchBytes: 32 << 10,
		MaxRecoveryMemory:  16 << 20,
	}
	store := openReady(t, dir, opts)
	seq := mustPut(t, store, "durable", "value")
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened := openReady(t, dir, opts)
	defer reopened.Close()
	value, err := reopened.Get(context.Background(), "durable", ReadOptions{})
	if err != nil || string(value) != "value" {
		t.Fatalf("durable read = %q, %v", value, err)
	}
	if reopened.Status().ReadableSeq != seq {
		t.Fatalf("recovered seq = %d, want %d", reopened.Status().ReadableSeq, seq)
	}
}

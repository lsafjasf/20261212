package wal

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestConcurrentWritesAndBackgroundMigration(t *testing.T) {
	w, dir := newTestWAL(t, 4096, true)
	const writers = 8
	const perWriter = 250
	const total = writers * perWriter

	var expectedMu sync.Mutex
	expected := make(map[string]struct{}, total)
	var appendErrors sync.Map

	migCtx, cancelMigration := context.WithCancel(context.Background())
	migLimiter := NewRateLimiter(4 << 20)
	var migrationWG sync.WaitGroup
	migrationWG.Add(1)
	go func() {
		defer migrationWG.Done()
		for {
			_, err := w.MigrateAll(migCtx, DefaultColdTier, MigrationOptions{Limiter: migLimiter})
			if migCtx.Err() != nil {
				return
			}
			if err != nil {
				appendErrors.Store("migration", err)
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()

	var writerWG sync.WaitGroup
	for g := 0; g < writers; g++ {
		writerWG.Add(1)
		go func(goroutineID int) {
			defer writerWG.Done()
			for i := 0; i < perWriter; i++ {
				payload := []byte(fmt.Sprintf("writer=%02d-record=%04d", goroutineID, i))
				expectedMu.Lock()
				expected[string(payload)] = struct{}{}
				expectedMu.Unlock()
				if _, err := w.Append(payload); err != nil {
					appendErrors.Store(fmt.Sprintf("append-%d-%d", goroutineID, i), err)
					return
				}
			}
		}(g)
	}
	writerWG.Wait()
	appendErrors.Range(func(key, value any) bool {
		t.Errorf("async workload error for %v: %v", key, value)
		return true
	})

	cancelMigration()
	migrationWG.Wait()
	if value, ok := appendErrors.Load("migration"); ok {
		t.Fatalf("migration loop: %v", value)
	}
	if err := w.Rotate(); err != nil {
		t.Fatalf("Rotate after writers: %v", err)
	}
	if _, err := w.MigrateAll(context.Background(), DefaultColdTier, MigrationOptions{}); err != nil {
		t.Fatalf("final MigrateAll: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := OpenLocal(dir, 4096, true)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	records, audit, err := reopened.ReadAll()
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if len(records) != total {
		t.Fatalf("records=%d want %d", len(records), total)
	}
	if audit.DuplicateSegmentReads != 0 || len(audit.SequenceGaps) != 0 {
		t.Fatalf("audit=%+v", audit)
	}
	for i, rec := range records {
		if rec.Seq != uint64(i) {
			t.Fatalf("sequence at %d is %d", i, rec.Seq)
		}
	}
	seen := make(map[string]struct{}, len(records))
	for _, rec := range records {
		seen[string(rec.Payload)] = struct{}{}
	}
	if len(seen) != total {
		t.Fatalf("unique payloads=%d want %d", len(seen), total)
	}
	expectedMu.Lock()
	defer expectedMu.Unlock()
	for payload := range expected {
		if _, ok := seen[payload]; !ok {
			t.Fatalf("missing payload %q", payload)
		}
	}
	if report, err := reopened.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	} else if report.Records != total {
		t.Fatalf("recovery records=%d", report.Records)
	}
}

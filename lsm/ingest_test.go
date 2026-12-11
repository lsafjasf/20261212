package lsm

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func mustGet(t *testing.T, db *DB, key string) []byte {
	t.Helper()
	value, ok, err := db.Get([]byte(key))
	if err != nil {
		t.Fatalf("Get(%s): %v", key, err)
	}
	if !ok {
		t.Fatalf("Get(%s) missing", key)
	}
	return value
}

func assertValue(t *testing.T, db *DB, key, want string) {
	t.Helper()
	if got := string(mustGet(t, db, key)); got != want {
		t.Fatalf("Get(%s)=%q want %q", key, got, want)
	}
}

func TestIngestIdempotentCompactionAndReopen(t *testing.T) {
	db := openTestDB(t)
	for i := 0; i < 3; i++ {
		if err := db.Put([]byte(keyString(i, 12)), []byte("old")); err != nil {
			t.Fatal(err)
		}
	}

	first := ingestSlice(t, db, "batch-1", recordsForRange(0, 3, "import"))
	if first.Reused || first.Keys != 3 {
		t.Fatalf("unexpected first result: %+v", first)
	}
	for i := 0; i < 3; i++ {
		assertValue(t, db, keyString(i, 12), fmt.Sprintf("import-%012d", i))
	}

	retry := ingestSlice(t, db, "batch-1", recordsForRange(0, 3, "different"))
	if !retry.Reused || retry.SegmentID != first.SegmentID || retry.Seq != first.Seq {
		t.Fatalf("retry not idempotent: first=%+v retry=%+v", first, retry)
	}
	if metrics := db.Metrics(); metrics.IngestReused != 1 || metrics.Segments != 1 {
		t.Fatalf("after retry metrics=%+v", metrics)
	}

	second := ingestSlice(t, db, "batch-2", recordsForRange(0, 3, "import2"))
	if second.Reused || second.SegmentID == first.SegmentID {
		t.Fatalf("second ingest result invalid: %+v", second)
	}
	for i := 0; i < 3; i++ {
		assertValue(t, db, keyString(i, 12), fmt.Sprintf("import2-%012d", i))
	}

	report, err := db.CompactAll()
	if err != nil {
		t.Fatalf("CompactAll: %v", err)
	}
	if report.OutputKeys != 3 || report.InputSegments != 3 || report.InputKeys != 9 {
		t.Fatalf("compaction report=%+v", report)
	}
	for i := 0; i < 3; i++ {
		assertValue(t, db, keyString(i, 12), fmt.Sprintf("import2-%012d", i))
	}
	if metrics := db.Metrics(); metrics.Segments != 1 {
		t.Fatalf("after compaction segments=%d want 1", metrics.Segments)
	}

	reopened := reopenTestDB(t, db)
	for i := 0; i < 3; i++ {
		assertValue(t, reopened, keyString(i, 12), fmt.Sprintf("import2-%012d", i))
	}
	afterReopenRetry := ingestSlice(t, reopened, "batch-1", recordsForRange(0, 3, "import"))
	if !afterReopenRetry.Reused || afterReopenRetry.Seq != first.Seq {
		t.Fatalf("idempotency lost after reopen: %+v", afterReopenRetry)
	}
	if _, err := reopened.CompactAll(); err != nil {
		t.Fatalf("reopen CompactAll: %v", err)
	}
	for i := 0; i < 3; i++ {
		assertValue(t, reopened, keyString(i, 12), fmt.Sprintf("import2-%012d", i))
	}
}

func TestIngestInterleavesWithPointWritesBySequence(t *testing.T) {
	db := openTestDB(t)
	records := recordsForRange(0, 100, "import")
	source := newBlockingSource(records)
	resultCh := make(chan IngestResult, 1)
	errCh := make(chan error, 1)
	go func() {
		result, err := db.IngestOrderedSource(context.Background(), source, IngestOptions{ID: "interleave"})
		if err != nil {
			errCh <- err
			return
		}
		resultCh <- result
	}()

	select {
	case <-source.started:
	case <-time.After(5 * time.Second):
		t.Fatal("ingest did not start")
	}
	if seq := db.CurrentSeq(); seq != 1 {
		t.Fatalf("ingest sequence=%d want 1", seq)
	}
	for i := 0; i < 100; i += 2 {
		key := keyString(i, 12)
		if err := db.Put([]byte(key), []byte("point-new")); err != nil {
			t.Fatalf("concurrent Put %s: %v", key, err)
		}
	}
	close(source.release)

	select {
	case result := <-resultCh:
		if result.Keys != 100 || result.Seq != 1 {
			t.Fatalf("unexpected ingest result=%+v", result)
		}
	case err := <-errCh:
		t.Fatalf("ingest failed: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("ingest did not finish")
	}

	for i := 0; i < 100; i++ {
		want := fmt.Sprintf("import-%012d", i)
		if i%2 == 0 {
			want = "point-new"
		}
		assertValue(t, db, keyString(i, 12), want)
	}

	if _, err := db.CompactAll(); err != nil {
		t.Fatalf("CompactAll during interleaved state: %v", err)
	}
	for i := 0; i < 100; i++ {
		want := fmt.Sprintf("import-%012d", i)
		if i%2 == 0 {
			want = "point-new"
		}
		assertValue(t, db, keyString(i, 12), want)
	}

	reopened := reopenTestDB(t, db)
	for i := 0; i < 100; i++ {
		want := fmt.Sprintf("import-%012d", i)
		if i%2 == 0 {
			want = "point-new"
		}
		assertValue(t, reopened, keyString(i, 12), want)
	}
}

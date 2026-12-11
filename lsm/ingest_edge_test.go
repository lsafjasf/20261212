package lsm

import (
	"context"
	"errors"
	"sync"
	"testing"
)

func TestIngestRejectsDuplicateAndOutOfOrder(t *testing.T) {
	db := openTestDB(t)

	duplicates := &sliceSource{records: []Record{
		{Key: []byte("same"), Value: []byte("first")},
		{Key: []byte("same"), Value: []byte("second")},
	}}
	_, err := db.IngestOrderedSource(context.Background(), duplicates, IngestOptions{ID: "dup-strict"})
	if !errors.Is(err, ErrDuplicateKey) {
		t.Fatalf("duplicate error=%v want ErrDuplicateKey", err)
	}
	if metrics := db.Metrics(); metrics.Segments != 0 || metrics.TempExtraBytes != 0 {
		t.Fatalf("failed ingest left state segments=%d extra=%d", metrics.Segments, metrics.TempExtraBytes)
	}

	coalesced := &sliceSource{records: []Record{
		{Key: []byte("same"), Value: []byte("first")},
		{Key: []byte("same"), Value: []byte("last")},
	}}
	result, err := db.IngestOrderedSource(context.Background(), coalesced, IngestOptions{
		ID:                 "dup-coalesced",
		CoalesceDuplicates: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Keys != 1 {
		t.Fatalf("coalesced keys=%d want 1", result.Keys)
	}
	assertValue(t, db, "same", "last")

	outOfOrder := &sliceSource{records: []Record{
		{Key: []byte("b"), Value: []byte("2")},
		{Key: []byte("a"), Value: []byte("1")},
	}}
	_, err = db.IngestOrderedSource(context.Background(), outOfOrder, IngestOptions{ID: "out-of-order"})
	if !errors.Is(err, ErrOutOfOrder) {
		t.Fatalf("order error=%v want ErrOutOfOrder", err)
	}
}

func TestConcurrentWritersIngestScanAndCompaction(t *testing.T) {
	db := openTestDB(t)
	const writers = 8
	const perWriter = 250

	var wg sync.WaitGroup
	for worker := 0; worker < writers; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				id := worker*perWriter + i
				key := []byte(keyString(1_000_000+id, 12))
				if err := db.Put(key, []byte("point")); err != nil {
					t.Errorf("Put %s: %v", key, err)
					return
				}
				if i%17 == 0 {
					if _, _, err := db.Get(key); err != nil {
						t.Errorf("Get %s: %v", key, err)
					}
				}
			}
		}(worker)
	}

	ingestDone := make(chan IngestResult, 1)
	go func() {
		result, err := db.IngestOrderedSource(
			context.Background(),
			&sliceSource{records: recordsForRange(0, 500, "bulk")},
			IngestOptions{ID: "concurrent-bulk"},
		)
		if err != nil {
			t.Errorf("concurrent ingest: %v", err)
			return
		}
		ingestDone <- result
	}()

	wg.Wait()
	select {
	case result := <-ingestDone:
		if result.Keys != 500 {
			t.Fatalf("ingest keys=%d want 500", result.Keys)
		}
	default:
		t.Fatal("ingest did not finish")
	}

	if _, err := db.CompactAll(); err != nil {
		t.Fatalf("Concurrent CompactAll: %v", err)
	}
	observed := 0
	if err := db.ScanLatest(func(Entry) error {
		observed++
		return nil
	}); err != nil {
		t.Fatalf("ScanLatest: %v", err)
	}
	want := writers*perWriter + 500
	if observed != want {
		t.Fatalf("observed unique keys=%d want %d", observed, want)
	}
}

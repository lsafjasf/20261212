package lsm

import (
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"
)

func TestWriteP99BudgetUnderConcurrentLoad(t *testing.T) {
	db := openTestDB(t)
	const writers = 8
	const perWriter = 2500
	latencies := make([]time.Duration, 0, writers*perWriter)
	var mu sync.Mutex
	var wg sync.WaitGroup
	barrier := make(chan struct{})

	for worker := 0; worker < writers; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			local := make([]time.Duration, 0, perWriter)
			<-barrier
			for i := 0; i < perWriter; i++ {
				key := []byte(fmt.Sprintf("p99-%02d-%08d", worker, i))
				start := time.Now()
				if err := db.Put(key, []byte("value-64-bytes-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")); err != nil {
					t.Errorf("Put: %v", err)
					return
				}
				local = append(local, time.Since(start))
			}
			mu.Lock()
			latencies = append(latencies, local...)
			mu.Unlock()
		}(worker)
	}
	close(barrier)
	wg.Wait()

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p99 := latencies[int(float64(len(latencies)-1)*0.99)]
	t.Logf("write samples=%d p50=%v p99=%v max=%v budget=150ms",
		len(latencies), latencies[len(latencies)/2], p99, latencies[len(latencies)-1])
	if p99 > 150*time.Millisecond {
		t.Fatalf("write p99=%v exceeds 150ms", p99)
	}
}

func TestTempExtraSpaceAfterIngestAndCompaction(t *testing.T) {
	db := openTestDB(t)
	records := recordsForRange(0, 20000, "space")
	result := ingestSlice(t, db, "space-test", records)
	if result.LogicalBytes == 0 {
		t.Fatal("missing logical bytes")
	}
	if report := db.TempSpace(); report.ExtraBytes != 0 || report.ManifestBytes > 4096 {
		t.Fatalf("unexpected space report: %+v", report)
	}
	if _, err := db.CompactAll(); err != nil {
		t.Fatal(err)
	}
	report := db.TempSpace()
	if report.ExtraBytes != 0 {
		t.Fatalf("obsolete/temp bytes after compaction=%d", report.ExtraBytes)
	}
	if report.LiveBytes <= 0 {
		t.Fatalf("live bytes=%d", report.LiveBytes)
	}
}

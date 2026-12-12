package counterstore

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
)

func TestConcurrentMergeReadsWritesAndCompaction(t *testing.T) {
	options := testOptions(t)
	options.SegmentMaxRecords = 32
	options.CompactThreshold = 4
	store, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}

	const writerCount = 8
	const readerCount = 8
	const updatesPerWriter = 250
	const hotUpdates = 500

	hotStarted := make(chan struct{})
	var writers sync.WaitGroup
	writers.Add(1)
	go func() {
		defer writers.Done()
		if err := store.Add("bench-hot", 1); err != nil {
			t.Errorf("first hot add: %v", err)
		}
		close(hotStarted)
		for i := 1; i < hotUpdates; i++ {
			if err := store.Add("bench-hot", 1); err != nil {
				t.Errorf("hot add %d: %v", i, err)
				return
			}
		}
	}()

	var expectedMu sync.Mutex
	expected := make(map[string]int64)
	for writerID := 0; writerID < writerCount; writerID++ {
		writers.Add(1)
		go func(id int) {
			defer writers.Done()
			rng := rand.New(rand.NewSource(int64(8500 + id)))
			local := make(map[string]int64)
			for i := 0; i < updatesPerWriter; i++ {
				key := fmt.Sprintf("concurrent-%06d", rng.Intn(80))
				if err := store.Add(key, 1); err != nil {
					t.Errorf("writer %d add %d: %v", id, i, err)
					return
				}
				local[key]++
			}
			expectedMu.Lock()
			for key, value := range local {
				expected[key] += value
			}
			expectedMu.Unlock()
		}(writerID)
	}

	var readWG sync.WaitGroup
	var zeroReads int64
	var regressionReads int64
	for readerID := 0; readerID < readerCount; readerID++ {
		readWG.Add(1)
		go func(id int) {
			defer readWG.Done()
			<-hotStarted
			last := int64(0)
			rng := rand.New(rand.NewSource(int64(9500 + id)))
			for i := 0; i < 300; i++ {
				value, ok := store.MergeGet("bench-hot")
				if !ok || value == 0 {
					atomic.AddInt64(&zeroReads, 1)
				}
				if value < last {
					atomic.AddInt64(&regressionReads, 1)
				}
				last = value
				if i%25 == 0 {
					_ = store.MergeAll()
					_, _ = store.MergeGet(fmt.Sprintf("concurrent-%06d", rng.Intn(80)))
				}
			}
		}(readerID)
	}
	readWG.Wait()
	writers.Wait()

	if zeroReads != 0 {
		t.Fatalf("zero hot reads = %d", zeroReads)
	}
	if regressionReads != 0 {
		t.Fatalf("regression hot reads = %d", regressionReads)
	}

	store.WaitForCompactions()
	if err := store.Compact(); err != nil {
		t.Fatalf("compact: %v", err)
	}
	expected["bench-hot"] = hotUpdates
	assertTotals(t, store.MergeAll(), expected)

	if err := store.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	reopened, err := Open(options)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	assertTotals(t, reopened.MergeAll(), expected)
}

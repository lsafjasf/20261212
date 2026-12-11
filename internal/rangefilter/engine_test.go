package rangefilter

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
)

func loadFixtureEngine(t *testing.T, keyCount, segmentCount int, target float64) *Engine {
	t.Helper()
	engine, err := NewEngine(Config{
		TargetFPR:        target,
		MemoryLimitBytes: DefaultMemoryLimit,
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	keysPerSegment := (keyCount + segmentCount - 1) / segmentCount
	for segmentIndex := 0; segmentIndex < segmentCount; segmentIndex++ {
		start := segmentIndex * keysPerSegment
		end := min(start+keysPerSegment, keyCount)
		entries := make([]Entry, 0, end-start)
		for id := start; id < end; id++ {
			entries = append(entries, Entry{
				Key:   fmt.Sprintf("%016d", uint64(2*id)),
				Value: []byte(fmt.Sprintf("value-%08d", id)),
			})
		}
		if _, err := engine.AddSegment(entries); err != nil {
			t.Fatalf("AddSegment %d: %v", segmentIndex, err)
		}
	}
	return engine
}

func TestEngineContractZeroMissesAndFPR(t *testing.T) {
	const keyCount = 100_000
	const segmentCount = 8
	engine := loadFixtureEngine(t, keyCount, segmentCount, 0.02)

	checked := 0
	for _, segment := range engine.Segments() {
		for _, entry := range segment.Entries() {
			checked++
			got, ok := engine.Get(entry.Key)
			if !ok || string(got.Value) != string(entry.Value) {
				t.Fatalf("existing key %s missing or mismatched", entry.Key)
			}
		}
	}
	if checked != keyCount {
		t.Fatalf("checked %d keys, want %d", checked, keyCount)
	}

	rng := rand.New(rand.NewSource(82745))
	probes := 20_000
	falsePositives := 0
	rangeRejected := 0
	filterNegative := 0
	for probe := 0; probe < probes; probe++ {
		id := rng.Intn(keyCount)
		key := fmt.Sprintf("%016d", uint64(2*id+1))
		if _, ok := engine.Get(key); ok {
			t.Fatalf("absent key %s returned found", key)
		}
		for _, segment := range engine.Segments() {
			result := segment.Lookup(key)
			switch {
			case result.RangeRejected:
				rangeRejected++
			case result.FilterNegative:
				filterNegative++
			case result.FalsePositive:
				falsePositives++
			}
		}
	}
	observedFPR := float64(falsePositives) / float64(probes)
	if observedFPR >= 0.03 {
		t.Fatalf("observed FPR %.4f >= 3%%", observedFPR)
	}
	if falsePositives+filterNegative+rangeRejected == 0 {
		t.Fatal("expected filter decisions to be recorded")
	}
	if memory := engine.FilterMemoryBytes(); memory > DefaultMemoryLimit {
		t.Fatalf("filter memory %d exceeds %d", memory, DefaultMemoryLimit)
	}
}

func TestEngineAdjustBudgetSwapsFiltersAtomically(t *testing.T) {
	engine := loadFixtureEngine(t, 20_000, 4, 0.02)
	report, err := engine.AdjustBudget(0.01)
	if err != nil {
		t.Fatalf("AdjustBudget: %v", err)
	}
	if report.Generation != 2 || engine.Budget().Generation != 2 {
		t.Fatalf("generation after adjust = %d/%d", report.Generation, engine.Budget().Generation)
	}
	if report.AppliedFPR != 0.01 {
		t.Fatalf("applied FPR = %v", report.AppliedFPR)
	}
	for _, segment := range engine.Segments() {
		state := segment.CurrentFilter()
		if state == nil || state.Generation != 2 || state.Bloom == nil {
			t.Fatalf("segment %d did not swap to generation 2", segment.ID())
		}
	}
	for id := 0; id < 20_000; id++ {
		key := fmt.Sprintf("%016d", uint64(2*id))
		if _, ok := engine.Get(key); !ok {
			t.Fatalf("key %s missing after budget rebuild", key)
		}
	}
}

func TestEngineConcurrentReadsAndBudgetAdjustments(t *testing.T) {
	engine := loadFixtureEngine(t, 30_000, 6, 0.02)
	var waitGroup sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		waitGroup.Add(1)
		go func(workerID int) {
			defer waitGroup.Done()
			rng := rand.New(rand.NewSource(int64(workerID + 1)))
			for iteration := 0; iteration < 1_000; iteration++ {
				id := rng.Intn(30_000)
				key := fmt.Sprintf("%016d", uint64(2*id))
				if _, ok := engine.Get(key); !ok {
					t.Errorf("worker %d lost existing key %s", workerID, key)
					return
				}
				absent := fmt.Sprintf("%016d", uint64(2*rng.Intn(30_000)+1))
				_, _ = engine.Get(absent)
			}
		}(worker)
	}
	for _, target := range []float64{0.025, 0.015, 0.02} {
		if _, err := engine.AdjustBudget(target); err != nil {
			t.Fatalf("concurrent AdjustBudget(%v): %v", target, err)
		}
	}
	waitGroup.Wait()
}

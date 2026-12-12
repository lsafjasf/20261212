package counterstore

import (
	"fmt"
	"maps"
	"testing"
)

func testOptions(t *testing.T) Options {
	t.Helper()
	return Options{
		Dir:               t.TempDir(),
		SegmentMaxRecords: 16,
		CompactThreshold:  4,
		MergeRead:         true,
		MemoryLimitMB:     448,
	}
}

func assertTotals(t *testing.T, got map[string]int64, want map[string]int64) {
	t.Helper()
	if !maps.Equal(got, want) {
		for key, expected := range want {
			actual, ok := got[key]
			if !ok {
				t.Errorf("missing key %q: expected %d", key, expected)
			} else if actual != expected {
				t.Errorf("key %q: got %d want %d", key, actual, expected)
			}
		}
		for key, actual := range got {
			if _, ok := want[key]; !ok {
				t.Errorf("unexpected key %q: got %d", key, actual)
			}
		}
		t.Fatalf("total maps differ: got=%v want=%v", got, want)
	}
}

func TestAddMergeRuntimeSwitchCompactionAndRestart(t *testing.T) {
	options := testOptions(t)
	store, err := Open(options)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	store.EnableMergeRead()
	if !store.MergeReadEnabled() {
		t.Fatal("merge read mode was not enabled")
	}

	expected := make(map[string]int64)
	for i := 0; i < 220; i++ {
		key := fmt.Sprintf("setup-%04d", i%40)
		delta := int64((i%40)%5 - 2)
		if err := store.Add(key, delta); err != nil {
			t.Fatalf("add setup %d: %v", i, err)
		}
		expected[key] += delta
	}
	for i := 0; i < 50; i++ {
		if err := store.Add("bench-hot", 1); err != nil {
			t.Fatalf("add hot %d: %v", i, err)
		}
		expected["bench-hot"]++
	}

	store.WaitForCompactions()
	if err := store.Compact(); err != nil {
		t.Fatalf("final compact: %v", err)
	}
	stats := store.Stats()
	if stats.SealedFragments != 1 {
		t.Fatalf("sealed fragments = %d, want 1 (stats=%+v)", stats.SealedFragments, stats)
	}
	if stats.Compactions == 0 {
		t.Fatal("expected at least one compaction")
	}
	assertTotals(t, store.MergeAll(), expected)

	rebuilt, err := store.RebuildFromFragments()
	if err != nil {
		t.Fatalf("rebuild from fragments: %v", err)
	}
	assertTotals(t, rebuilt, expected)

	if err := store.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	reopened, err := Open(options)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	if !reopened.MergeReadEnabled() {
		t.Fatal("merge read option was not restored")
	}
	assertTotals(t, reopened.MergeAll(), expected)

	restartedRebuild, err := reopened.RebuildFromFragments()
	if err != nil {
		t.Fatalf("reopened rebuild: %v", err)
	}
	assertTotals(t, restartedRebuild, expected)
}

func TestMergeGetReturnsCumulativeValue(t *testing.T) {
	store, err := Open(testOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, ok := store.MergeGet("missing"); ok {
		t.Fatal("missing key reported present")
	}
	for i := 0; i < 15; i++ {
		if err := store.Add("counter", int64(i%3)); err != nil {
			t.Fatal(err)
		}
	}
	value, ok := store.MergeGet("counter")
	if !ok || value != 15 {
		t.Fatalf("MergeGet = (%d,%v), want (15,true)", value, ok)
	}
}

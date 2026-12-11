package rangefilter

import (
	"testing"
)

func TestMemTableFlushGetDeleteAndTombstone(t *testing.T) {
	engine := DefaultEngine()
	engine.Put("a", []byte("one"))
	engine.Put("b", []byte("two"))

	segment, err := engine.FlushMemTable()
	if err != nil {
		t.Fatalf("FlushMemTable: %v", err)
	}
	if segment.Len() != 2 {
		t.Fatalf("segment length = %d, want 2", segment.Len())
	}
	if got, ok := engine.Get("a"); !ok || string(got.Value) != "one" {
		t.Fatalf("Get(a) = %+v,%v", got, ok)
	}

	engine.Delete("a")
	engine.Put("c", []byte("three"))
	if _, err := engine.FlushMemTable(); err != nil {
		t.Fatalf("second FlushMemTable: %v", err)
	}

	if _, ok := engine.Get("a"); ok {
		t.Fatal("tombstone in newer segment did not shadow older value")
	}
	if got, ok := engine.Get("b"); !ok || string(got.Value) != "two" {
		t.Fatalf("Get(b) = %+v,%v", got, ok)
	}
	if got, ok := engine.Get("c"); !ok || string(got.Value) != "three" {
		t.Fatalf("Get(c) = %+v,%v", got, ok)
	}
}

func TestFlushEmptyMemTableReturnsError(t *testing.T) {
	engine := DefaultEngine()
	if _, err := engine.FlushMemTable(); err != ErrEmptySegment {
		t.Fatalf("err = %v, want ErrEmptySegment", err)
	}
}

func TestScanAllAndScanRange(t *testing.T) {
	engine := loadFixtureEngine(t, 10_000, 2, 0.02)
	count := 0
	var previous string
	engine.ScanAll(func(entry Entry) bool {
		if count > 0 && entry.Key < previous {
			t.Fatalf("scan order broken at %s after %s", entry.Key, previous)
		}
		previous = entry.Key
		count++
		return true
	})
	if count != 10_000 {
		t.Fatalf("ScanAll count = %d, want 10000", count)
	}

	rangeCount := 0
	engine.ScanRange("0000000000001000", "0000000000002000", func(entry Entry) bool {
		if entry.Key < "0000000000001000" || entry.Key > "0000000000002000" {
			t.Fatalf("ScanRange returned out-of-range key %s", entry.Key)
		}
		rangeCount++
		return true
	})
	if rangeCount == 0 {
		t.Fatal("ScanRange returned no records")
	}
}

func TestMetricsSnapshotCountsDecisions(t *testing.T) {
	engine := loadFixtureEngine(t, 1_000, 2, 0.02)
	if _, ok := engine.Get("0000000000000000"); !ok {
		t.Fatal("expected first fixture key")
	}
	for _, key := range []string{"0000000000000001", "0000000000000003"} {
		_, _ = engine.Get(key)
	}
	snapshot := engine.Metrics().Snapshot()
	if snapshot.Lookups != 3 {
		t.Fatalf("Lookups = %d, want 3", snapshot.Lookups)
	}
	if snapshot.ExactHits != 1 {
		t.Fatalf("ExactHits = %d, want 1", snapshot.ExactHits)
	}
}

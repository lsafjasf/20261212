package lsm

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"
	"time"
)

func testOptions(t *testing.T) Options {
	t.Helper()
	opts := DefaultOptions(t.TempDir())
	opts.MemtableBytes = 48 << 10
	opts.TargetFileBytes = 96 << 10
	opts.MaxFiles = 12
	opts.HighCardinalityPrefixes = 256
	opts.ShortKeyBytes = 32
	opts.Mode = ModeAuto
	return opts
}

func testKey(i int) []byte {
	key := make([]byte, 12)
	key[0] = byte(i >> 8)
	key[1] = byte(i)
	copy(key[2:], fmt.Sprintf("%010d", i))
	return key
}

func testValue(i, round int) []byte {
	out := make([]byte, 192)
	copy(out, fmt.Sprintf("value:%06d:%03d:", i, round))
	for j := 28; j < len(out); j++ {
		out[j] = byte('a' + (i+j+round)%26)
	}
	return out
}

func mustPut(t *testing.T, engine *Engine, key, value []byte) {
	t.Helper()
	if err := engine.Put(key, value); err != nil {
		t.Fatalf("Put(%q): %v", key, err)
	}
}

func mustDelete(t *testing.T, engine *Engine, key []byte) {
	t.Helper()
	if err := engine.Delete(key); err != nil {
		t.Fatalf("Delete(%q): %v", key, err)
	}
}

func TestPutGetDeleteAndFlush(t *testing.T) {
	engine, err := Open(testOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	mustPut(t, engine, []byte("a"), []byte("one"))
	mustPut(t, engine, []byte("b"), []byte("two"))
	if err := engine.Flush(); err != nil {
		t.Fatal(err)
	}
	mustPut(t, engine, []byte("a"), []byte("three"))
	mustDelete(t, engine, []byte("b"))

	if value, ok, err := engine.Get([]byte("a")); err != nil || !ok || string(value) != "three" {
		t.Fatalf("Get(a) = %q, %v, %v", value, ok, err)
	}
	if _, ok, err := engine.Get([]byte("b")); err != nil || ok {
		t.Fatalf("Get(b) should be deleted, got ok=%v err=%v", ok, err)
	}
	if _, err := engine.CompactOnce(); err != nil {
		t.Fatal(err)
	}
	if value, ok, err := engine.Get([]byte("a")); err != nil || !ok || string(value) != "three" {
		t.Fatalf("Get(a) after compaction = %q, %v, %v", value, ok, err)
	}
}

func TestPrefixReclaimKeepsFileCountBounded(t *testing.T) {
	opts := testOptions(t)
	engine, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	reference := make(map[string][]byte)
	order := rand.New(rand.NewSource(7)).Perm(12000)
	for _, i := range order {
		key := testKey(i)
		value := testValue(i, 0)
		mustPut(t, engine, key, value)
		reference[string(key)] = value
	}
	if err := engine.Flush(); err != nil {
		t.Fatal(err)
	}

	stats := engine.Stats()
	if !stats.PrefixReclaim {
		t.Fatalf("expected automatic prefix reclaim mode, stats=%+v", stats)
	}
	if stats.MaxFilesObserved > opts.MaxFiles+1 {
		t.Fatalf("file count not bounded: observed=%d limit=%d stats=%+v", stats.MaxFilesObserved, opts.MaxFiles, stats)
	}
	if _, err := engine.ForceCompact(); err != nil {
		t.Fatal(err)
	}
	assertDataset(t, engine, reference)
	stats = engine.Stats()
	if stats.SpaceAmplification > 1.4 {
		t.Fatalf("space amplification %.3f > 1.4", stats.SpaceAmplification)
	}
	if stats.TempPeakRatio > 0.12+1e-9 {
		t.Fatalf("temporary-space ratio %.4f > 0.12", stats.TempPeakRatio)
	}
}

func TestTenCompactionRoundsPreserveQueriesAndSpace(t *testing.T) {
	opts := testOptions(t)
	engine, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	reference := make(map[string][]byte)
	for i := 0; i < 9000; i++ {
		key := testKey(i)
		value := testValue(i, 0)
		mustPut(t, engine, key, value)
		reference[string(key)] = value
	}
	var writeLatencies []time.Duration
	for round := 1; round <= 10; round++ {
		for i := 0; i < 9000; i += 3 {
			key := testKey(i + round)
			value := testValue(i+round, round)
			start := time.Now()
			mustPut(t, engine, key, value)
			writeLatencies = append(writeLatencies, time.Since(start))
			reference[string(key)] = value
		}
		if _, err := engine.CompactOnce(); err != nil {
			t.Fatalf("round %d compaction: %v", round, err)
		}
		assertDataset(t, engine, reference)
	}
	stats := engine.Stats()
	if stats.SpaceAmplification > 1.4 {
		t.Fatalf("space amplification %.3f > 1.4", stats.SpaceAmplification)
	}
	if p99 := percentile(writeLatencies, 0.99); p99 > 135*time.Millisecond {
		t.Fatalf("write p99 %s > 135ms", p99)
	}
	if stats.TempPeakRatio > 0.12+1e-9 {
		t.Fatalf("temporary-space ratio %.4f > 0.12", stats.TempPeakRatio)
	}
}

func TestWALRecovery(t *testing.T) {
	opts := testOptions(t)
	engine, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	mustPut(t, engine, testKey(1), testValue(1, 1))
	mustPut(t, engine, testKey(2), testValue(2, 1))
	if err := engine.Flush(); err != nil {
		t.Fatal(err)
	}
	mustPut(t, engine, testKey(1), testValue(1, 2))
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	value, ok, err := reopened.Get(testKey(1))
	if err != nil || !ok || !bytes.Equal(value, testValue(1, 2)) {
		t.Fatalf("recovered value mismatch: ok=%v err=%v", ok, err)
	}
	if _, ok, err := reopened.Get(testKey(2)); err != nil || !ok {
		t.Fatalf("second recovered key missing: ok=%v err=%v", ok, err)
	}
}

func assertDataset(t *testing.T, engine *Engine, reference map[string][]byte) {
	t.Helper()
	entries, err := engine.Scan(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != len(reference) {
		t.Fatalf("scan count=%d reference=%d", len(entries), len(reference))
	}
	for _, entry := range entries {
		want, ok := reference[string(entry.Key)]
		if !ok {
			t.Fatalf("unexpected key %q", entry.Key)
		}
		if !bytes.Equal(entry.Value, want) {
			t.Fatalf("value mismatch for %q", entry.Key)
		}
	}
}

func percentile(values []time.Duration, p float64) time.Duration {
	if len(values) == 0 {
		return 0
	}
	copied := append([]time.Duration(nil), values...)
	for i := 1; i < len(copied); i++ {
		item := copied[i]
		j := i - 1
		for j >= 0 && copied[j] > item {
			copied[j+1] = copied[j]
			j--
		}
		copied[j+1] = item
	}
	idx := int(float64(len(copied)-1) * p)
	return copied[idx]
}

package counterstore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestCorruptSealedFragmentIsRejected(t *testing.T) {
	options := testOptions(t)
	options.SegmentMaxRecords = 2
	options.CompactThreshold = 100

	store, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if err := store.Add(fmt.Sprintf("key-%d", i), 1); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	manifest, err := loadManifest(options.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest.Fragments) < 2 {
		t.Fatalf("expected sealed fragments, got %+v", manifest.Fragments)
	}
	target := filepath.Join(options.Dir, manifest.Fragments[0].Path)
	data, err := os.ReadFile(target)
	if err != nil {
		t.Fatal(err)
	}
	data[fragmentHeaderSize+recordHeaderSize] ^= 0xff
	if err := os.WriteFile(target, data, 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := Open(options); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open error = %v, want ErrCorrupt", err)
	}
}

func TestTornActiveTailIsIgnored(t *testing.T) {
	options := testOptions(t)
	options.SegmentMaxRecords = 100
	store, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	expected := make(map[string]int64)
	for i := 0; i < 12; i++ {
		key := fmt.Sprintf("active-%02d", i)
		delta := int64(i % 4)
		if err := store.Add(key, delta); err != nil {
			t.Fatal(err)
		}
		expected[key] += delta
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	activePath := filepath.Join(options.Dir, fragmentFileName(1))
	tail, err := os.OpenFile(activePath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tail.Write([]byte("CMRG\x00\x00partial-torn-record")); err != nil {
		t.Fatal(err)
	}
	if err := tail.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(options)
	if err != nil {
		t.Fatalf("open with torn tail: %v", err)
	}
	defer reopened.Close()
	assertTotals(t, reopened.MergeAll(), expected)
	if stats := reopened.Stats(); stats.ActiveRecords != 12 {
		t.Fatalf("active records = %d, want 12", stats.ActiveRecords)
	}
}

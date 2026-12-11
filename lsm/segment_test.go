package lsm

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestSegmentWriterReaderRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "segment-000000000001.seg")
	writer, err := CreateSegment(path, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	want := []Entry{
		{Key: []byte("a"), Value: []byte("value-a"), Seq: 10},
		{Key: []byte("b"), Value: []byte("value-b"), Seq: 11},
		{Key: []byte("c"), Value: nil, Seq: 12, Tombstone: true},
		{Key: []byte("d"), Value: []byte("value-d"), Seq: 13},
	}
	for _, entry := range want {
		if err := writer.Add(entry); err != nil {
			t.Fatal(err)
		}
	}
	info, err := writer.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if info.Count != uint64(len(want)) || info.Size <= 0 {
		t.Fatalf("bad info: %+v", info)
	}
	meta := SegmentMeta{ID: 1, FileName: filepath.Base(path), Size: info.Size}
	reader, err := OpenSegment(path, meta)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	for _, entry := range want {
		got, ok, err := reader.Get(entry.Key)
		if err != nil {
			t.Fatalf("Get %s: %v", entry.Key, err)
		}
		if !ok {
			t.Fatalf("Get %s missing", entry.Key)
		}
		if got.Seq != entry.Seq || got.Tombstone != entry.Tombstone || !bytes.Equal(got.Value, entry.Value) {
			t.Fatalf("Get %s = %+v, want %+v", entry.Key, got, entry)
		}
	}
	if _, ok, err := reader.Get([]byte("e")); err != nil || ok {
		t.Fatalf("missing key result ok=%v err=%v", ok, err)
	}
	if _, ok, err := reader.Get([]byte("0")); err != nil || ok {
		t.Fatalf("before-first result ok=%v err=%v", ok, err)
	}

	it := reader.Iterator()
	count := 0
	for {
		entry, ok, err := it.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		if !bytes.Equal(entry.Key, want[count].Key) {
			t.Fatalf("iterator order %d: got %s want %s", count, entry.Key, want[count].Key)
		}
		count++
	}
	if count != len(want) {
		t.Fatalf("iterator count=%d want %d", count, len(want))
	}
}

func TestSegmentDetectsCorruptRecord(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bad.seg")
	writer, err := CreateSegment(path, 7, 16)
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Add(Entry{Key: []byte("k"), Value: []byte("v"), Seq: 1}); err != nil {
		t.Fatal(err)
	}
	info, err := writer.Finish()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[segmentHeaderSize+10] ^= 0xff
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	reader, err := OpenSegment(path, SegmentMeta{ID: 7, FileName: "bad.seg", Size: info.Size})
	if err != nil {
		return
	}
	defer reader.Close()
	if _, _, err := reader.Get([]byte("k")); err == nil {
		t.Fatal("expected corruption error")
	}
}

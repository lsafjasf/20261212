package takeover

import (
	"bytes"
	"testing"
)

func TestTableEncodeDecodeDeterministicDigest(t *testing.T) {
	first, digest, err := TaskTable("chaos-task-000001")
	if err != nil {
		t.Fatal(err)
	}
	second, digest2, err := TaskTable("chaos-task-000001")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first, second) || digest != digest2 {
		t.Fatal("table output is not deterministic")
	}
	if len(first) != tableSize {
		t.Fatalf("size=%d want %d", len(first), tableSize)
	}
	task, err := DecodeTaskTable(first)
	if err != nil || task != "chaos-task-000001" {
		t.Fatalf("decode task=%q err=%v", task, err)
	}
	name := OutputName(task, digest)
	gotTask, gotDigest, err := ParseOutputName(name)
	if err != nil || gotTask != task || gotDigest != digest {
		t.Fatalf("parse name: task=%q digest=%q err=%v", gotTask, gotDigest, err)
	}
}

func TestTableRejectsCorruptionAndNonCanonicalPadding(t *testing.T) {
	data, _, err := TaskTable("task-a")
	if err != nil {
		t.Fatal(err)
	}
	bad := append([]byte(nil), data...)
	bad[40] ^= 0xff
	if _, err := DecodeTaskTable(bad); err == nil {
		t.Fatal("corrupt table accepted")
	}
	bad = append([]byte(nil), data...)
	bad[22] = 1
	if _, err := DecodeTaskTable(bad); err == nil {
		t.Fatal("non-canonical padding accepted")
	}
}

func TestMergeSegmentsNewerValueWinsAndKeysSorted(t *testing.T) {
	old := []Record{
		{Key: "b", Value: []byte("b1"), Seq: 1},
		{Key: "a", Value: []byte("a1"), Seq: 2},
	}
	newer := []Record{
		{Key: "a", Value: []byte("a2"), Seq: 4},
		{Key: "c", Value: []byte("c3"), Seq: 3},
		{Key: "b", Tombstone: true, Seq: 5},
	}
	got := MergeSegments(old, newer)
	if len(got) != 2 {
		t.Fatalf("records=%d want 2: %#v", len(got), got)
	}
	if got[0].Key != "a" || string(got[0].Value) != "a2" || got[0].Seq != 4 {
		t.Fatalf("wrong a record: %#v", got[0])
	}
	if got[1].Key != "c" || got[1].Seq != 3 {
		t.Fatalf("wrong c record: %#v", got[1])
	}
}

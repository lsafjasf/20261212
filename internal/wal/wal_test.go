package wal

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestAppendReplayAndReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "acks.log")
	w, err := OpenWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"one", "two", "three"} {
		if err := w.Append([]byte(s)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	w, err = OpenWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Append([]byte("four")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	got, err := ReadAll(path)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"one", "two", "three", "four"}
	if len(got) != len(want) {
		t.Fatalf("records=%d want %d", len(got), len(want))
	}
	for i := range want {
		if string(got[i]) != want[i] {
			t.Fatalf("record %d=%q want %q", i, got[i], want[i])
		}
	}
}

func TestReadAllIgnoresTornTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "torn.log")
	w, err := OpenWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Append([]byte("complete")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{9, 0, 0}); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	got, err := ReadAll(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || string(got[0]) != "complete" {
		t.Fatalf("unexpected records: %q", got)
	}
}

func TestReadAllDetectsCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bad.log")
	w, err := OpenWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Append([]byte("abcdef")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("x"), 9); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	_, err = ReadAll(path)
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err=%v want ErrCorrupt", err)
	}
}

func TestReplaceIsReplayable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "checkpoint")
	if err := Replace(path, []byte("seq=42")); err != nil {
		t.Fatal(err)
	}
	if err := Replace(path, []byte("seq=43")); err != nil {
		t.Fatal(err)
	}
	got, err := ReadAll(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || string(got[0]) != "seq=43" {
		t.Fatalf("unexpected checkpoint: %q", got)
	}
}

func TestAppendBatchIsReplayable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "batch.log")
	w, err := OpenWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.AppendBatch([][]byte{[]byte("a"), []byte("bb"), []byte("ccc")}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := ReadAll(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || string(got[0]) != "a" ||
		string(got[1]) != "bb" || string(got[2]) != "ccc" {
		t.Fatalf("unexpected batch: %q", got)
	}
}

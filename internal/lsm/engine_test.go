package lsm

import (
	"os"
	"path/filepath"
	"testing"
)

func TestPutGetDeleteAndSequence(t *testing.T) {
	engine := openTestEngine(t, tempDir(t))

	seq1 := mustPut(t, engine, "alpha", "v1")
	seq2 := mustPut(t, engine, "beta", "b")
	if seq2 != seq1+1 {
		t.Fatalf("sequences not contiguous: %d then %d", seq1, seq2)
	}
	requireValue(t, engine, "alpha", "v1")
	requireValue(t, engine, "beta", "b")

	mustPut(t, engine, "alpha", "v2")
	requireValue(t, engine, "alpha", "v2")

	mustDelete(t, engine, "beta")
	requireMissing(t, engine, "beta")

	if err := engine.Put([]byte(""), []byte("x")); err != ErrEmptyKey {
		t.Fatalf("empty key error = %v, want ErrEmptyKey", err)
	}
}

func TestSnapshotPinsPointInTime(t *testing.T) {
	engine := openTestEngine(t, tempDir(t))
	mustPut(t, engine, "k", "one")

	snap, err := engine.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer snap.Close()
	if snap.Seq() != 1 {
		t.Fatalf("snapshot seq = %d, want 1", snap.Seq())
	}

	mustPut(t, engine, "k", "two")
	mustDelete(t, engine, "gone")
	mustPut(t, engine, "gone", "resurrected?") // later put after delete is a new version

	value, ok, err := snap.Get([]byte("k"))
	if err != nil || !ok || string(value) != "one" {
		t.Fatalf("snapshot k = %q ok=%v err=%v, want one", value, ok, err)
	}
	if _, ok, err := snap.Get([]byte("gone")); err != nil || ok {
		t.Fatalf("snapshot gone should be absent (never written at fence): ok=%v err=%v", ok, err)
	}
	requireValue(t, engine, "k", "two")
	requireValue(t, engine, "gone", "resurrected?")
}

func TestRestartRecoversWALAndSST(t *testing.T) {
	dir := tempDir(t)
	engine := openTestEngine(t, dir)
	for i := 0; i < 200; i++ {
		mustPut(t, engine, string(keyf(i)), "value-"+padInt(i))
	}
	// Force several flushes/compactions, then leave some writes only in WAL.
	if _, err := engine.CompactAll(); err != nil {
		t.Fatalf("CompactAll: %v", err)
	}
	for i := 200; i < 260; i++ {
		mustPut(t, engine, string(keyf(i)), "wal-"+padInt(i))
	}
	if err := engine.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(testOptions(dir))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	for i := 0; i < 260; i++ {
		want := "value-" + padInt(i)
		if i >= 200 {
			want = "wal-" + padInt(i)
		}
		requireValue(t, reopened, string(keyf(i)), want)
	}
}

func TestWALTornTailIgnored(t *testing.T) {
	dir := tempDir(t)
	path := filepath.Join(dir, "wal-000000001.log")
	wal, err := openWALSegment(path, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := wal.append(Entry{Key: []byte("k"), Value: []byte("v"), Seq: 1, Kind: KindPut}); err != nil {
		t.Fatal(err)
	}
	if err := wal.syncClose(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte{0x50, 0x42, 0x57, 0x4c, 1, 0, 0}) // partial garbage tail
	_ = f.Close()

	var applied int
	err = replayWAL(path, func(entry Entry) error {
		applied++
		if string(entry.Key) != "k" || string(entry.Value) != "v" || entry.Seq != 1 {
			t.Fatalf("bad recovered entry: %+v", entry)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("replayWAL: %v", err)
	}
	if applied != 1 {
		t.Fatalf("applied = %d, want 1", applied)
	}
}

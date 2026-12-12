package lsm

import (
	"testing"
)

func TestBackupMultipleShardsAndRollover(t *testing.T) {
	engine := openTestEngine(t, tempDir(t))
	const n = 4000
	expected := make(map[string][]byte, n)
	for i := 0; i < n; i++ {
		key := string(keyf(i))
		value := "value-" + padInt(i) + "-padding-padding"
		mustPut(t, engine, key, value)
		expected[key] = []byte(value)
	}
	if err := engine.Flush(); err != nil {
		t.Fatal(err)
	}

	dir := backupPath(t, "multi-shard")
	// Force frequent shard rollover (and block rollover via the small test
	// block size inherited from testOptions).
	info, err := engine.Backup(dir, WithShardBytes(4096))
	if err != nil {
		t.Fatalf("Backup with tiny shard limit: %v", err)
	}
	if info.Shards < 2 {
		t.Fatalf("expected multiple shards, got %d", info.Shards)
	}
	reader, err := OpenBackup(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(reader.Manifest().Shards) != info.Shards {
		t.Fatalf("manifest shards %d != info %d", len(reader.Manifest().Shards), info.Shards)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	diff, err := CompareBackupToMap(dir, expected, nil)
	if err != nil {
		t.Fatal(err)
	}
	if diff.Missing+diff.Extra+diff.Mismatch != 0 {
		t.Fatalf("multi-shard backup diff: %+v", diff)
	}

	restored, err := RestoreBackup(dir, tempDir(t))
	if err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	defer restored.Close()
	restoredMap, err := restored.Dump()
	if err != nil {
		t.Fatal(err)
	}
	if len(restoredMap) != n {
		t.Fatalf("restored %d keys, want %d", len(restoredMap), n)
	}
	for key, value := range expected {
		if string(restoredMap[key]) != string(value) {
			t.Fatalf("restored mismatch at %s", key)
		}
	}
}

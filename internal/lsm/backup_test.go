package lsm

import (
	"errors"
	"io"
	"math/rand"
	"testing"
)

func seedAndWave(t *testing.T, engine *Engine, n int, round int) {
	t.Helper()
	rng := rand.New(rand.NewSource(int64(round + 1)))
	for i := 0; i < n; i++ {
		key := string(keyf(i))
		if round == 0 {
			mustPut(t, engine, key, "seed-"+padInt(i))
			continue
		}
		switch rng.Intn(10) {
		case 0, 1, 2:
			mustDelete(t, engine, key)
		default:
			mustPut(t, engine, key, "r"+itoa(round)+"-v"+itoa(rng.Intn(8))+"-"+padInt(i))
		}
	}
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var buf [12]byte
	pos := len(buf)
	for i > 0 {
		pos--
		buf[pos] = byte('0' + i%10)
		i /= 10
	}
	return string(buf[pos:])
}

func TestBackupEqualsSourceSnapshot(t *testing.T) {
	engine := openTestEngine(t, tempDir(t))
	seedAndWave(t, engine, 240, 0)
	for round := 1; round <= 3; round++ {
		seedAndWave(t, engine, 240, round)
		if _, err := engine.CompactAll(); err != nil {
			t.Fatalf("CompactAll round %d: %v", round, err)
		}
	}

	snapshot, err := engine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	// Keep the snapshot open while the source keeps moving and compacting.
	seedAndWave(t, engine, 240, 9)
	if _, err := engine.CompactAll(); err != nil {
		t.Fatal(err)
	}

	dir := backupPath(t, "snap-backup")
	info, err := engine.BackupWithSnapshot(dir, snapshot)
	if err != nil {
		t.Fatalf("BackupWithSnapshot: %v", err)
	}
	expected, err := snapshot.DumpLive()
	if err != nil {
		t.Fatal(err)
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}

	if info.KeyCount != int64(len(expected)) {
		t.Fatalf("backup key count %d != snapshot live %d", info.KeyCount, len(expected))
	}
	diff, err := CompareBackupToMap(dir, expected, nil)
	if err != nil {
		t.Fatalf("CompareBackupToMap: %v", err)
	}
	if diff.Missing+diff.Extra+diff.Mismatch != 0 {
		t.Fatalf("backup vs source snapshot diff = %+v", diff)
	}

	reader, err := OpenBackup(dir)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for {
		_, _, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("reader Next: %v", err)
		}
		count++
	}
	_ = reader.Close()
	if count != len(expected) {
		t.Fatalf("reader records %d != %d", count, len(expected))
	}
}

func TestBackupDeletedKeysNeverResurrect(t *testing.T) {
	engine := openTestEngine(t, tempDir(t))
	const n = 300
	seedAndWave(t, engine, n, 0)

	deleted := make(map[string]struct{})
	for round := 1; round <= 4; round++ {
		rng := rand.New(rand.NewSource(int64(100 + round)))
		for i := 0; i < n; i++ {
			key := string(keyf(i))
			switch rng.Intn(4) {
			case 0:
				mustDelete(t, engine, key)
				deleted[key] = struct{}{}
			case 1:
				mustPut(t, engine, key, "update-"+itoa(round)+"-"+padInt(i))
			default:
				mustPut(t, engine, key, "base-"+padInt(i))
			}
		}
		if _, err := engine.CompactAll(); err != nil {
			t.Fatal(err)
		}
	}

	dir := backupPath(t, "no-resurrect")
	info, err := engine.Backup(dir)
	if err != nil {
		t.Fatalf("Backup: %v", err)
	}
	expected, err := engine.Dump()
	if err != nil {
		t.Fatal(err)
	}
	diff, err := CompareBackupToMap(dir, expected, deleted)
	if err != nil {
		t.Fatal(err)
	}
	if diff.Extra != 0 || diff.Resurrected != 0 || diff.Missing != 0 || diff.Mismatch != 0 {
		t.Fatalf("resurrection/diff failure: %+v info=%+v", diff, info)
	}

	// Aggressive compaction of the live source after the backup must not change
	// the exported bytes or bring deleted keys back.
	if _, err := engine.CompactAll(); err != nil {
		t.Fatal(err)
	}
	diff2, err := CompareBackupToMap(dir, expected, deleted)
	if err != nil {
		t.Fatal(err)
	}
	if diff2.Resurrected != 0 || diff2.Extra != 0 {
		t.Fatalf("post-compaction backup changed: %+v", diff2)
	}

	restoreDir := tempDir(t)
	restored, err := RestoreBackup(dir, restoreDir)
	if err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	defer restored.Close()
	restoredMap, err := restored.Dump()
	if err != nil {
		t.Fatal(err)
	}
	if len(restoredMap) != len(expected) {
		t.Fatalf("restored keys %d != expected %d", len(restoredMap), len(expected))
	}
	for key, value := range expected {
		got, ok := restoredMap[key]
		if !ok || string(got) != string(value) {
			t.Fatalf("restored key %s mismatch ok=%v", key, ok)
		}
	}
	// Keys whose winning version at the fence is a tombstone (deleted at the
	// snapshot, not merely deleted in an earlier round and re-inserted).
	for key := range deleted {
		if _, live := expected[key]; live {
			continue
		}
		if _, present := restoredMap[key]; present {
			t.Fatalf("deleted key %s resurrected after restore", key)
		}
	}
}

func TestBackupSpaceOverheadUnderTenPercent(t *testing.T) {
	engine := openTestEngine(t, tempDir(t))
	const n = 3000
	key := make([]byte, 16)
	value := make([]byte, 128)
	for i := 0; i < n; i++ {
		copy(key, "K")
		for j := 0; j < 8; j++ {
			key[8+j] = byte('0' + (i/pow10(7-j))%10)
		}
		copy(value, "V")
		for j := 16; j < len(value); j++ {
			value[j] = byte('a' + (i+j)%26)
		}
		if _, err := engine.PutVersion(append([]byte(nil), key...), append([]byte(nil), value...)); err != nil {
			t.Fatal(err)
		}
	}
	if err := engine.Flush(); err != nil {
		t.Fatal(err)
	}
	dir := backupPath(t, "space")
	info, err := engine.Backup(dir)
	if err != nil {
		t.Fatal(err)
	}
	limit := float64(info.LogicalBytes) * 1.10
	if float64(info.BackupBytes) > limit {
		t.Fatalf("backup bytes %d exceed 110%% of logical %d (ratio %.4f)",
			info.BackupBytes, info.LogicalBytes, info.ExtraRatio)
	}
	if info.ExtraRatio > 0.10 {
		t.Fatalf("extra ratio %.4f > 0.10", info.ExtraRatio)
	}
}

func pow10(n int) int {
	out := 1
	for i := 0; i < n; i++ {
		out *= 10
	}
	return out
}

func TestBackupRejectsDuplicateAndMissingManifest(t *testing.T) {
	engine := openTestEngine(t, tempDir(t))
	mustPut(t, engine, "k", "v")
	dir := backupPath(t, "dup")
	if _, err := engine.Backup(dir); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Backup(dir); !errors.Is(err, ErrBackupExists) {
		t.Fatalf("second backup error = %v, want ErrBackupExists", err)
	}
	if _, err := OpenBackup(t.TempDir()); err != ErrBadBackup {
		t.Fatalf("OpenBackup empty dir error = %v, want ErrBadBackup", err)
	}
}

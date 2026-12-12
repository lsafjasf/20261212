package lsm

import (
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type oracleOp struct {
	seq   uint64
	key   string
	value string
	del   bool
}

type opLog struct {
	mu  sync.Mutex
	ops []oracleOp
}

func (l *opLog) add(op oracleOp) {
	l.mu.Lock()
	l.ops = append(l.ops, op)
	l.mu.Unlock()
}

// reconstruct returns the expected live map and tombstone key set at seq S.
func (l *opLog) reconstruct(seq uint64) (map[string][]byte, map[string]struct{}) {
	l.mu.Lock()
	ops := append([]oracleOp(nil), l.ops...)
	l.mu.Unlock()
	sort.Slice(ops, func(i, j int) bool { return ops[i].seq < ops[j].seq })
	want := make(map[string][]byte)
	deleted := make(map[string]struct{})
	for _, op := range ops {
		if op.seq > seq {
			break
		}
		if op.del {
			delete(want, op.key)
			deleted[op.key] = struct{}{}
		} else {
			want[op.key] = []byte(op.value)
			delete(deleted, op.key)
		}
	}
	return want, deleted
}

func TestConcurrentWritesCompactionAndBackups(t *testing.T) {
	dir := tempDir(t)
	opts := testOptions(dir)
	opts.MemtableBytes = 64 << 10
	opts.BlockBytes = 8 << 10
	opts.TargetFileBytes = 1 << 20
	engine, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	const n = 400
	log := &opLog{}
	for i := 0; i < n; i++ {
		key := string(keyf(i))
		seq, err := engine.PutVersion([]byte(key), []byte("seed-"+padInt(i)))
		if err != nil {
			t.Fatal(err)
		}
		log.add(oracleOp{seq: seq, key: key, value: "seed-" + padInt(i)})
	}

	var stopCompact atomic.Bool
	var compactWG sync.WaitGroup
	compactWG.Add(1)
	go func() {
		defer compactWG.Done()
		for !stopCompact.Load() {
			if _, err := engine.CompactAll(); err != nil && err != ErrClosed {
				t.Errorf("CompactAll: %v", err)
				return
			}
		}
	}()

	const writers = 4
	const perWriter = 250
	var writerWG sync.WaitGroup
	var startBarrier sync.WaitGroup
	startBarrier.Add(writers)
	for w := 0; w < writers; w++ {
		writerWG.Add(1)
		go func(worker int) {
			defer writerWG.Done()
			rng := rand.New(rand.NewSource(int64(9000 + worker)))
			startBarrier.Done()
			for i := 0; i < perWriter; i++ {
				idx := rng.Intn(n)
				key := string(keyf(idx))
				if rng.Intn(10) < 3 {
					seq, err := engine.DeleteVersion([]byte(key))
					if err != nil {
						t.Errorf("Delete: %v", err)
						return
					}
					log.add(oracleOp{seq: seq, key: key, del: true})
				} else {
					value := "w" + itoa(worker) + "-" + itoa(i) + "-" + padInt(idx)
					seq, err := engine.PutVersion([]byte(key), []byte(value))
					if err != nil {
						t.Errorf("Put: %v", err)
						return
					}
					log.add(oracleOp{seq: seq, key: key, value: value})
				}
				if i%37 == 0 {
					time.Sleep(time.Millisecond)
				}
			}
		}(w)
	}

	// Backups overlap the writer/compaction stream.
	type backupResult struct {
		dir  string
		seq  uint64
		info *BackupInfo
	}
	var backups []backupResult
	for b := 0; b < 3; b++ {
		time.Sleep(120 * time.Millisecond)
		bDir := backupPath(t, "concurrent-backup-"+itoa(b))
		info, err := engine.Backup(bDir)
		if err != nil {
			t.Fatalf("backup %d: %v", b, err)
		}
		backups = append(backups, backupResult{dir: bDir, seq: info.SnapshotSeq, info: info})
	}

	writerWG.Wait()
	stopCompact.Store(true)
	compactWG.Wait()

	for b, backup := range backups {
		want, deleted := log.reconstruct(backup.seq)
		diff, err := CompareBackupToMap(backup.dir, want, deleted)
		if err != nil {
			t.Fatalf("backup %d compare: %v", b, err)
		}
		if diff.Missing+diff.Extra+diff.Mismatch != 0 || diff.Resurrected != 0 {
			t.Fatalf("backup %d (seq=%d): diff=%+v want=%d", b, backup.seq, diff, len(want))
		}
		// This stress workload uses very short keys/values, where per-record
		// framing is a large fraction of payload; the 10% gate is enforced by
		// TestBackupSpaceOverheadUnderTenPercent and the benchmark with
		// representative value sizes. Here only sanity-check accounting.
		if backup.info.BackupBytes < backup.info.LogicalBytes {
			t.Fatalf("backup %d bytes %d < logical %d", b, backup.info.BackupBytes, backup.info.LogicalBytes)
		}
		// Restore the middle backup through the production write path.
		if b == 1 {
			restored, err := RestoreBackup(backup.dir, tempDir(t))
			if err != nil {
				t.Fatalf("restore backup %d: %v", b, err)
			}
			restoredMap, err := restored.Dump()
			if err != nil {
				t.Fatal(err)
			}
			if len(restoredMap) != len(want) {
				t.Fatalf("restored count %d != %d", len(restoredMap), len(want))
			}
			for key, value := range want {
				if string(restoredMap[key]) != string(value) {
					t.Fatalf("restored mismatch at %s", key)
				}
			}
			if err := restored.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestBackgroundCompactionLoop(t *testing.T) {
	dir := tempDir(t)
	opts := testOptions(dir)
	opts.CompactionInterval = 5 * time.Millisecond
	engine, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	for round := 0; round < 6; round++ {
		for i := 0; i < 120; i++ {
			mustPut(t, engine, string(keyf(i)), "round"+itoa(round)+"-"+padInt(i))
		}
		time.Sleep(30 * time.Millisecond)
	}
	if err := engine.Flush(); err != nil {
		t.Fatal(err)
	}
	stats := engine.Stats()
	if stats.Compactions == 0 {
		t.Fatal("background loop never compacted")
	}
	expected, err := engine.Dump()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 120; i++ {
		want := "round5-" + padInt(i)
		if string(expected[string(keyf(i))]) != want {
			t.Fatalf("key %s = %q, want %q", keyf(i), expected[string(keyf(i))], want)
		}
	}
}

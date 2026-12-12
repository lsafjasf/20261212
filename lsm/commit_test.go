package lsm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestConfirmationThreeStates(t *testing.T) {
	ctx := context.Background()
	release := make(chan struct{})
	cfg := DefaultConfig(t.TempDir())
	cfg.ConfirmTimeout = 5 * time.Millisecond
	cfg.Fsync = func(f *os.File) error {
		<-release
		return f.Sync()
	}
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		_ = db.Close()
	}()

	if got := db.Status("unknown"); got != StateNotCommitted {
		t.Fatalf("unknown state = %s", got)
	}
	timeoutCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	res, err := db.PutWithID(timeoutCtx, "slow", []byte("k"), []byte("v"))
	if err == nil || !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("slow write error = %v", err)
	}
	if res.State != StatePendingRecovery {
		t.Fatalf("slow write state = %s", res.State)
	}
	if got := db.Status("slow"); got != StatePendingRecovery {
		t.Fatalf("pending lookup = %s", got)
	}
	conf, err := db.Confirm(ctx, "slow")
	if !errors.Is(err, ErrConfirmationTimed) || conf.State != StatePendingRecovery {
		t.Fatalf("confirm before settle = %+v %v", conf, err)
	}
	close(release)
	conf, err = db.AwaitCommit(ctx, "slow")
	if err != nil || conf.State != StatePersisted {
		t.Fatalf("confirm after settle = %+v %v", conf, err)
	}
}

func TestFsyncFailureNeverReportsSuccess(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	var calls atomic.Int32
	cfg := DefaultConfig(dir)
	cfg.Fsync = func(f *os.File) error {
		if calls.Add(1) == 1 {
			return errors.New("injected fsync failure")
		}
		return f.Sync()
	}
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	res, err := db.PutWithID(ctx, "uncertain", []byte("k"), []byte("v"))
	if err == nil || !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("write error = %v", err)
	}
	if res.State == StatePersisted {
		t.Fatal("fsync failure reported persisted")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	switch got := db.Status("uncertain"); got {
	case StatePersisted:
		if _, ok, err := db.Get(ctx, []byte("k")); err != nil || !ok {
			t.Fatalf("persisted record missing: %v %v", ok, err)
		}
	case StateNotCommitted:
		if _, ok, _ := db.Get(ctx, []byte("k")); ok {
			t.Fatal("not-committed record visible")
		}
	default:
		t.Fatalf("unexpected final state %s", got)
	}
}

func TestTornWALTailDoesNotProduceFalseCommit(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg := DefaultConfig(dir)
	cfg.FlushOnClose = false
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.PutWithID(ctx, "valid", []byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	paths, err := filepath.Glob(filepath.Join(dir, "wal-*.log"))
	if err != nil || len(paths) != 1 {
		t.Fatalf("wal paths = %v %v", paths, err)
	}
	frame := appendFrame(nil, encodeRecord(record{
		RequestID: "torn",
		Key:       []byte("b"),
		Value:     []byte("2"),
		Seq:       99,
	}))
	f, err := os.OpenFile(paths[0], os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(frame[:len(frame)-3]); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if got := db.Status("valid"); got != StatePersisted {
		t.Fatalf("valid state = %s", got)
	}
	if got := db.Status("torn"); got != StateNotCommitted {
		t.Fatalf("torn state = %s", got)
	}
	if db.Metrics().TornWALRecords == 0 {
		t.Fatal("torn record was not reported")
	}
	if _, ok, _ := db.Get(ctx, []byte("b")); ok {
		t.Fatal("torn write became visible")
	}
}

func TestConcurrentSameRequestAppliesOnce(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t, nil)
	const callers = 24
	var wg sync.WaitGroup
	var persisted, duplicates atomic.Int32
	errs := make(chan error, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := db.PutWithID(ctx, "same", []byte("key"), []byte("value"))
			if err != nil {
				errs <- err
				return
			}
			if res.State != StatePersisted {
				errs <- fmt.Errorf("state %s", res.State)
				return
			}
			if res.Duplicate {
				duplicates.Add(1)
			} else {
				persisted.Add(1)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if persisted.Load() != 1 || duplicates.Load() != callers-1 {
		t.Fatalf("persisted=%d duplicates=%d", persisted.Load(), duplicates.Load())
	}
	m := db.Metrics()
	if m.Persisted != 1 || m.DuplicateApplications != 0 {
		t.Fatalf("metrics = %+v", m)
	}
	value, ok, err := db.Get(ctx, []byte("key"))
	if err != nil || !ok || string(value) != "value" {
		t.Fatalf("get = %q %v %v", value, ok, err)
	}
}

func TestRetryDuringSlowCommitJoinsOneApplication(t *testing.T) {
	ctx := context.Background()
	release := make(chan struct{})
	cfg := DefaultConfig(t.TempDir())
	cfg.Fsync = func(f *os.File) error {
		<-release
		return f.Sync()
	}
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	res, err := db.PutWithID(short, "retry", []byte("k"), []byte("v"))
	if err == nil || res.State != StatePendingRecovery {
		t.Fatalf("first write = %+v %v", res, err)
	}
	done := make(chan WriteResult, 1)
	go func() {
		r, _ := db.PutWithID(ctx, "retry", []byte("k"), []byte("v"))
		done <- r
	}()
	time.Sleep(10 * time.Millisecond)
	close(release)
	retry := <-done
	if retry.State != StatePersisted || !retry.Duplicate {
		t.Fatalf("retry = %+v", retry)
	}
	if got := db.Metrics().Persisted; got != 1 {
		t.Fatalf("persisted count = %d", got)
	}
}

func TestDuplicateSurvivesFlushAndCompaction(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg := DefaultConfig(dir)
	cfg.MemTableBytes = 1
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	first, err := db.PutWithID(ctx, "old", []byte("key"), []byte("old-value"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := db.PutWithID(ctx, "new", []byte("key"), []byte("new-value"))
	if err != nil {
		t.Fatal(err)
	}
	if first.Seq >= second.Seq {
		t.Fatal("sequence did not advance")
	}
	if err := db.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	retry, err := db.PutWithID(ctx, "old", []byte("key"), []byte("old-value"))
	if err != nil {
		t.Fatal(err)
	}
	if !retry.Duplicate || retry.Seq != first.Seq {
		t.Fatalf("retry = %+v", retry)
	}
	value, ok, err := db.Get(ctx, []byte("key"))
	if err != nil || !ok || string(value) != "new-value" {
		t.Fatalf("value after duplicate = %q %v %v", value, ok, err)
	}
}

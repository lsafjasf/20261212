package stagedlsm

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"testing"
	"time"
)

func TestReadOnlyBypassP95AndMemoryBudget(t *testing.T) {
	dir := t.TempDir()
	store := openReady(t, dir, testOptions())
	const checkpointKeys = 30000
	const suffixKeys = 10000
	value := []byte("0123456789abcdef0123456789abcdef")
	for i := 0; i < checkpointKeys; i++ {
		if _, err := store.Put(context.Background(), fmt.Sprintf("base-%06d", i), value); err != nil {
			t.Fatalf("base Put %d: %v", i, err)
		}
	}
	forceCheckpoint(t, store)
	for i := 0; i < suffixKeys; i++ {
		if _, err := store.Put(context.Background(), fmt.Sprintf("tail-%06d", i), value); err != nil {
			t.Fatalf("tail Put %d: %v", i, err)
		}
	}
	crashStore(t, store)

	entered := make(chan struct{})
	resume := make(chan struct{})
	var once sync.Once
	target := uint64(checkpointKeys + suffixKeys - 256)
	opts := testOptions()
	opts.RecoveryBatchBytes = 128 << 10
	opts.OnRecoveryProgress = func(progress RecoveryProgress) {
		if progress.Completed || progress.ReadableSeq < target {
			return
		}
		once.Do(func() {
			close(entered)
			<-resume
		})
	}

	reopened, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("recovery never entered bypass observation point")
	}

	status := reopened.Status()
	if status.Mode != ModeReadOnlyBypass {
		t.Fatalf("mode = %s, want read-only-bypass", status.Mode)
	}
	if status.MemoryBytes > 256<<20 {
		t.Fatalf("extra recovery memory = %d, want <= 256 MiB", status.MemoryBytes)
	}

	const queries = 10000
	latencies := make([]time.Duration, 0, queries)
	random := rand.New(rand.NewSource(71))
	for i := 0; i < queries; i++ {
		key := fmt.Sprintf("base-%06d", random.Intn(checkpointKeys))
		start := time.Now()
		value, err := reopened.Get(context.Background(), key, ReadOptions{})
		latencies = append(latencies, time.Since(start))
		if err != nil || len(value) == 0 {
			t.Fatalf("bypass Get %d: len=%d err=%v", i, len(value), err)
		}
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[(len(latencies)*95)/100]
	if p95 > 130*time.Millisecond {
		t.Fatalf("bypass query p95 = %s, want <= 130ms", p95)
	}
	t.Logf("bypass p95=%s memory=%d bytes", p95, status.MemoryBytes)

	close(resume)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	if err := reopened.WaitForRecovery(ctx); err != nil {
		t.Fatalf("WaitForRecovery: %v", err)
	}
}

func TestRecoveryMemoryBudgetFailsClosedAndCanRetry(t *testing.T) {
	dir := t.TempDir()
	store := openReady(t, dir, testOptions())
	value := make([]byte, 256)
	for i := 0; i < 500; i++ {
		if _, err := store.Put(context.Background(), fmt.Sprintf("key-%04d", i), value); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	crashStore(t, store)

	opts := testOptions()
	opts.RecoveryBatchBytes = 1
	opts.RecoveryBatchEntries = 1
	opts.MaxRecoveryMemory = 10 << 10
	limited, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("Open with tiny budget: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	err = limited.WaitForRecovery(ctx)
	cancel()
	if !errors.Is(err, ErrRecoveryMemory) {
		t.Fatalf("WaitForRecovery = %v, want ErrRecoveryMemory", err)
	}
	status := limited.Status()
	if status.Mode != ModeReadOnlyBypass || status.WritableSeq != 0 {
		t.Fatalf("budget failure opened write frontier: %+v", status)
	}
	if status.ReadableSeq == 0 || status.LastError == "" {
		t.Fatalf("partial verified prefix not reported: %+v", status)
	}
	if _, err := limited.Put(context.Background(), "blocked", []byte("x")); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("write after budget failure = %v, want ErrReadOnly", err)
	}
	if err := limited.Close(); err != nil {
		t.Fatalf("Close limited store: %v", err)
	}

	retry := testOptions()
	retry.MaxRecoveryMemory = 4 << 20
	reopened := openReady(t, dir, retry)
	defer reopened.Close()
	status = reopened.Status()
	if status.ReadableSeq != 500 || status.WritableSeq != 500 {
		t.Fatalf("retry recovered %d/%d, want 500/500",
			status.ReadableSeq, status.WritableSeq)
	}
}

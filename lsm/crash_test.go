package lsm

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"
)

func TestCrashRecoveryExactStateAndIdempotentRetry(t *testing.T) {
	if os.Getenv("LSM_CRASH_HELPER") == "1" {
		t.Skip("helper process is driven by the parent test")
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrashHelperProcess$")
	cmd.Env = append(os.Environ(),
		"LSM_CRASH_HELPER=1",
		"LSM_CRASH_DIR="+dir,
	)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("helper should exit abruptly, output=%s", out)
	}

	ctx := context.Background()
	cfg := DefaultConfig(dir)
	start := time.Now()
	db, err := Open(cfg)
	if err != nil {
		t.Fatalf("open after crash: %v\n%s", err, out)
	}
	defer db.Close()
	if elapsed := time.Since(start); elapsed > 8*time.Second {
		t.Fatalf("recovery took %s", elapsed)
	}

	const count = 500
	for i := 0; i < count; i++ {
		key := []byte(fmt.Sprintf("crash-%04d", i))
		value, ok, err := db.Get(ctx, key)
		if err != nil || !ok || string(value) != fmt.Sprintf("value-%04d", i) {
			t.Fatalf("key %d: value=%q ok=%v err=%v", i, value, ok, err)
		}
		conf, err := db.Confirm(ctx, fmt.Sprintf("crash-%04d", i))
		if err != nil || conf.State != StatePersisted {
			t.Fatalf("confirm %d: %+v %v", i, conf, err)
		}
	}
	retry, err := db.PutWithID(ctx, fmt.Sprintf("crash-%04d", count-1),
		[]byte(fmt.Sprintf("crash-%04d", count-1)),
		[]byte(fmt.Sprintf("value-%04d", count-1)))
	if err != nil || !retry.Duplicate || retry.State != StatePersisted {
		t.Fatalf("idempotent retry: %+v %v", retry, err)
	}
	m := db.Metrics()
	if m.FalseSuccess != 0 || m.DuplicateApplications != 0 {
		t.Fatalf("unsafe metrics: %+v", m)
	}
}

func TestCrashHelperProcess(t *testing.T) {
	if os.Getenv("LSM_CRASH_HELPER") != "1" {
		return
	}
	dir := os.Getenv("LSM_CRASH_DIR")
	cfg := DefaultConfig(dir)
	cfg.FlushOnClose = false
	db, err := Open(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	ctx := context.Background()
	const count = 500
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("crash-%04d", i)
		key := []byte(id)
		value := []byte(fmt.Sprintf("value-%04d", i))
		res, err := db.PutWithID(ctx, id, key, value)
		if err != nil || res.State != StatePersisted {
			fmt.Fprintf(os.Stderr, "write %d: %+v %v\n", i, res, err)
			os.Exit(3)
		}
	}
	// Deliberately bypass Close and the test framework's normal cleanup.
	os.Exit(23)
}

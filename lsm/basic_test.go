package lsm

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func openTestDB(t *testing.T, mutate func(*Config)) *DB {
	t.Helper()
	cfg := DefaultConfig(t.TempDir())
	cfg.MemTableBytes = 64 << 10
	if mutate != nil {
		mutate(&cfg)
	}
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestBasicWriteConfirmReopen(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultConfig(t.TempDir())
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	res, err := db.PutWithID(ctx, "req-1", []byte("k"), []byte("v"))
	if err != nil {
		t.Fatal(err)
	}
	if res.State != StatePersisted || res.Duplicate {
		t.Fatalf("unexpected result: %+v", res)
	}
	again, err := db.PutWithID(ctx, "req-1", []byte("k"), []byte("v"))
	if err != nil {
		t.Fatal(err)
	}
	if !again.Duplicate || again.State != StatePersisted {
		t.Fatalf("duplicate not reused: %+v", again)
	}
	if got := db.Status("missing"); got != StateNotCommitted {
		t.Fatalf("missing status = %s", got)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	value, ok, err := db.Get(ctx, []byte("k"))
	if err != nil || !ok || string(value) != "v" {
		t.Fatalf("get after reopen = %q %v %v", value, ok, err)
	}
	conf, err := db.Confirm(ctx, "req-1")
	if err != nil || conf.State != StatePersisted {
		t.Fatalf("confirm after reopen: %+v %v", conf, err)
	}
}

func TestManyWritesAndDelete(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t, func(c *Config) { c.MemTableBytes = 32 << 10 })
	for i := 0; i < 300; i++ {
		id := fmt.Sprintf("r-%03d", i)
		key := []byte(fmt.Sprintf("key-%03d", i))
		if _, err := db.PutWithID(ctx, id, key, []byte("value")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Delete(ctx, "del-1", []byte("key-007")); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := db.Get(ctx, []byte("key-007")); ok {
		t.Fatal("deleted key is visible")
	}
	if err := db.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	if got := db.Metrics().Flushes; got == 0 {
		t.Fatal("expected flushes")
	}
	deadline := time.Now().Add(time.Second)
	for db.MemoryUsage() > 2<<20 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
}

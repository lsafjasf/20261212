package lsm

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestConcurrentCompactionAndClose(t *testing.T) {
	for round := 0; round < 12; round++ {
		cfg := DefaultConfig(t.TempDir())
		cfg.MemTableBytes = 1
		db, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		for i := 0; i < 12; i++ {
			id := fmt.Sprintf("r-%02d-%02d", round, i)
			if _, err := db.PutWithID(ctx, id, []byte(id), []byte("v")); err != nil {
				t.Fatal(err)
			}
		}
		compactDone := make(chan error, 1)
		closeDone := make(chan error, 1)
		go func() { compactDone <- db.Compact(ctx) }()
		go func() { closeDone <- db.Close() }()
		for compactDone != nil || closeDone != nil {
			select {
			case err := <-compactDone:
				if err != nil && err != ErrClosed && err != context.Canceled {
					t.Fatalf("compact: %v", err)
				}
				compactDone = nil
			case err := <-closeDone:
				if err != nil {
					t.Fatalf("close: %v", err)
				}
				closeDone = nil
			case <-time.After(5 * time.Second):
				t.Fatal("compaction/close deadlock")
			}
		}
	}
}

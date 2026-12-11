package engine

import (
	"context"
	"testing"
	"time"
)

func TestSchedulerLanesAreIndependent(t *testing.T) {
	scheduler := NewScheduler(1, 1)

	scanRelease, err := scheduler.AcquireScan(context.Background())
	if err != nil {
		t.Fatalf("acquire scan: %v", err)
	}

	// The full scan lane must not block an online small-read permit.
	done := make(chan struct{})
	go func() {
		onlineRelease, err := scheduler.AcquireOnline(context.Background())
		if err == nil {
			onlineRelease()
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("online read was blocked by a saturated scan lane")
	}

	// The second scan permit must queue until the first is released.
	queued := make(chan struct{})
	go func() {
		release, err := scheduler.AcquireScan(context.Background())
		if err == nil {
			release()
		}
		close(queued)
	}()
	select {
	case <-queued:
		t.Fatal("scan lane exceeded its permit limit")
	case <-time.After(20 * time.Millisecond):
	}
	scanRelease()
	select {
	case <-queued:
	case <-time.After(time.Second):
		t.Fatal("queued scan did not acquire after release")
	}
}

func TestSchedulerRespectsContextCancel(t *testing.T) {
	scheduler := NewScheduler(1, 1)
	release, err := scheduler.AcquireScan(context.Background())
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer release()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := scheduler.AcquireScan(ctx); err == nil {
		t.Fatal("expected context cancellation error")
	}
}

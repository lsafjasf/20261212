package wal

import (
	"context"
	"testing"
	"time"
)

func TestMigrationRateLimiterPacesCopy(t *testing.T) {
	w, _ := newTestWAL(t, 1<<20, false)
	payload := make([]byte, 1024)
	for i := range payload {
		payload[i] = byte(i)
	}
	const records = 600
	for i := 0; i < records; i++ {
		if _, err := w.Append(payload); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Rotate(); err != nil {
		t.Fatal(err)
	}
	report, err := w.MigrateSegment(context.Background(), 1, DefaultColdTier, MigrationOptions{
		RateBytesPerSecond: 1 << 20,
	})
	if err != nil {
		t.Fatalf("throttled migration: %v", err)
	}
	if report.Bytes < 600*1024 {
		t.Fatalf("copied bytes=%d", report.Bytes)
	}
	if report.CopyDuration < 350*time.Millisecond {
		t.Fatalf("copy duration=%s, rate limit did not pace migration", report.CopyDuration)
	}
	if report.ThroughputBps > 1_500_000 {
		t.Fatalf("throughput=%.0f B/s exceeds throttle allowance", report.ThroughputBps)
	}
	t.Logf("throttled copy: bytes=%d duration=%s throughput=%.0f B/s",
		report.Bytes, report.CopyDuration, report.ThroughputBps)
}

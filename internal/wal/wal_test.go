package wal

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func newTestWAL(t *testing.T, segmentBytes int64, syncEach bool) (*WAL, string) {
	t.Helper()
	dir := t.TempDir()
	w, err := OpenLocal(dir, segmentBytes, syncEach)
	if err != nil {
		t.Fatalf("OpenLocal: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w, dir
}

func assertSequentialRecords(t *testing.T, w *WAL, want int, payloadFor func(int) []byte) ReadAudit {
	t.Helper()
	records, audit, err := w.ReadAll()
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if len(records) != want {
		t.Fatalf("records=%d want %d; audit=%+v", len(records), want, audit)
	}
	if audit.DuplicateSegmentReads != 0 {
		t.Fatalf("duplicate segment reads=%d", audit.DuplicateSegmentReads)
	}
	for i, rec := range records {
		if rec.Seq != uint64(i) {
			t.Fatalf("seq[%d]=%d", i, rec.Seq)
		}
		if payloadFor != nil {
			if got := string(rec.Payload); got != string(payloadFor(i)) {
				t.Fatalf("payload[%d]=%q want %q", i, got, payloadFor(i))
			}
		}
	}
	return audit
}

func TestAppendReadAndRestart(t *testing.T) {
	w, dir := newTestWAL(t, 1<<20, true)
	const count = 250
	payload := func(i int) []byte { return []byte(fmt.Sprintf("payload-%04d", i)) }
	for i := 0; i < count; i++ {
		seq, err := w.Append(payload(i))
		if err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
		if seq != uint64(i) {
			t.Fatalf("seq=%d want %d", seq, i)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := OpenLocal(dir, 1<<20, true)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	audit := assertSequentialRecords(t, reopened, count, payload)
	if audit.SegmentReads < 1 {
		t.Fatal("expected at least one segment read")
	}
	report, err := reopened.Recover()
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if report.Records != count || len(report.ChecksumFailures) != 0 {
		t.Fatalf("recovery report=%+v", report)
	}
}

func TestRotationCreatesMultipleSegments(t *testing.T) {
	w, _ := newTestWAL(t, 2048, true)
	const count = 240
	for i := 0; i < count; i++ {
		if _, err := w.Append([]byte(fmt.Sprintf("rotation-record-%04d", i))); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	catalog := w.Catalog()
	if len(catalog.Segments) < 5 {
		t.Fatalf("segments=%d want >=5", len(catalog.Segments))
	}
	audit := assertSequentialRecords(t, w, count, nil)
	if audit.SegmentReads != len(catalog.Segments) {
		t.Fatalf("segment reads=%d catalog=%d", audit.SegmentReads, len(catalog.Segments))
	}
}

func TestSwitchWriteTierCutoverBudgetAndContinues(t *testing.T) {
	w, dir := newTestWAL(t, 4096, true)
	for i := 0; i < 60; i++ {
		if _, err := w.Append([]byte(fmt.Sprintf("before-switch-%04d", i))); err != nil {
			t.Fatal(err)
		}
	}
	switchReport, err := w.SwitchWriteTier(DefaultColdTier)
	if err != nil {
		t.Fatalf("SwitchWriteTier: %v", err)
	}
	if switchReport.Cutover > 10*time.Second {
		t.Fatalf("cutover=%s exceeds 10s", switchReport.Cutover)
	}
	if switchReport.FromTier != DefaultHotTier || switchReport.ToTier != DefaultColdTier {
		t.Fatalf("bad switch report: %+v", switchReport)
	}
	for i := 0; i < 120; i++ {
		if _, err := w.Append([]byte(fmt.Sprintf("after-switch-%04d", i))); err != nil {
			t.Fatalf("append after switch %d: %v", i, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenLocal(dir, 4096, true)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	assertSequentialRecords(t, reopened, 180, nil)

	summary, err := reopened.MigrateAll(context.Background(), DefaultColdTier, MigrationOptions{})
	if err != nil {
		t.Fatalf("MigrateAll: %v", err)
	}
	if summary.Segments == 0 {
		t.Fatal("expected hot segments to migrate")
	}
	catalog := reopened.Catalog()
	for _, info := range catalog.Segments {
		if info.Tier != DefaultColdTier {
			t.Fatalf("segment %d remains on %s", info.ID, info.Tier)
		}
	}
	assertSequentialRecords(t, reopened, 180, nil)
	if _, err := reopened.Recover(); err != nil {
		t.Fatalf("post-migration recovery: %v", err)
	}
}

func TestRecoveryWithinFifteenSeconds(t *testing.T) {
	w, dir := newTestWAL(t, 4096, false)
	const count = 5000
	payload := make([]byte, 80)
	for i := range payload {
		payload[i] = byte('a' + i%26)
	}
	for i := 0; i < count; i++ {
		if _, err := w.Append(payload); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	openStart := time.Now()
	reopened, err := OpenLocal(dir, 4096, false)
	openDuration := time.Since(openStart)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	recovery, err := reopened.Recover()
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	total := openDuration + recovery.Duration
	t.Logf("open=%s recover=%s total=%s segments=%d records=%d",
		openDuration, recovery.Duration, total, recovery.SegmentsRead, recovery.Records)
	if total > 15*time.Second {
		t.Fatalf("recovery total %s exceeds 15s", total)
	}
	if recovery.Records != count {
		t.Fatalf("recovered records=%d want %d", recovery.Records, count)
	}
}

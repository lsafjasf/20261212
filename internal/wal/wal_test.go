package wal

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"
)

func openTestWAL(t *testing.T, dir string, opts Options) *WAL {
	t.Helper()
	w, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func mustAppend(t *testing.T, w *WAL, payload []byte) Record {
	t.Helper()
	rec, err := w.Append(payload)
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

func collect(t *testing.T, dir string) ([]Record, RecoveryInfo) {
	t.Helper()
	var records []Record
	info, err := Replay(dir, func(rec Record) error {
		cp := append([]byte(nil), rec.Payload...)
		rec.Payload = cp
		records = append(records, rec)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return records, info
}

func TestAppendReplayAndSegmentRotation(t *testing.T) {
	dir := t.TempDir()
	w := openTestWAL(t, dir, Options{SegmentBytes: 1024, Layout: LayoutV1})
	for i := 0; i < 40; i++ {
		payload := bytes.Repeat([]byte{byte(i)}, 180)
		rec := mustAppend(t, w, payload)
		if rec.LSN != uint64(i+1) {
			t.Fatalf("lsn = %d, want %d", rec.LSN, i+1)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	segments, err := listSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(segments) < 5 {
		t.Fatalf("segments = %d, want multiple", len(segments))
	}
	records, info := collect(t, dir)
	if len(records) != 40 {
		t.Fatalf("records = %d, want 40", len(records))
	}
	if info.LastLSN != 40 || info.LastLayout != LayoutV1 {
		t.Fatalf("info = %+v", info)
	}
	for i, rec := range records {
		if rec.LSN != uint64(i+1) || !bytes.Equal(rec.Payload, bytes.Repeat([]byte{byte(i)}, 180)) {
			t.Fatalf("record %d mismatch", i)
		}
	}
}

func TestStatusSyncAndNoopSwitch(t *testing.T) {
	dir := t.TempDir()
	w := openTestWAL(t, dir, Options{Layout: LayoutV1})
	status := w.Status()
	if status.Layout != LayoutV1 || status.NextLSN != 1 || status.ActiveSegment == "" {
		t.Fatalf("initial status = %+v", status)
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	result, err := w.SwitchLayout(LayoutV1)
	if err != nil {
		t.Fatal(err)
	}
	if result.From != LayoutV1 || result.To != LayoutV1 {
		t.Fatalf("no-op switch = %+v", result)
	}
	if w.Status().SwitchCount != 0 {
		t.Fatal("no-op switch was recorded")
	}
	mustAppend(t, w, []byte("status"))
	if status := w.Status(); status.NextLSN != 2 || status.ActiveBytes == 0 {
		t.Fatalf("post-append status = %+v", status)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestAppendBatchCommitsWholeBatch(t *testing.T) {
	dir := t.TempDir()
	w := openTestWAL(t, dir, Options{Layout: LayoutV2})
	entries := make([]Entry, 128)
	for i := range entries {
		entries[i] = Entry{TxnID: uint64(i / 8), Payload: []byte(fmt.Sprintf("entry-%03d", i))}
	}
	records, err := w.AppendBatch(entries)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != len(entries) {
		t.Fatalf("records = %d", len(records))
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got, info := collect(t, dir)
	if len(got) != 128 || info.LastLSN != 128 {
		t.Fatalf("records=%d info=%+v", len(got), info)
	}
	for i := range got {
		if got[i].TxnID != uint64(i/8) || string(got[i].Payload) != fmt.Sprintf("entry-%03d", i) {
			t.Fatalf("record %d = %+v", i, got[i])
		}
	}
}

func TestRejectedPayloadDoesNotPoisonWriter(t *testing.T) {
	dir := t.TempDir()
	w := openTestWAL(t, dir, Options{Layout: LayoutV2})
	tooLarge := make([]byte, MaxPayloadBytes+1)
	if _, err := w.Append(tooLarge); err == nil {
		t.Fatal("expected oversized payload rejection")
	}
	if rec := mustAppend(t, w, []byte("writer-still-usable")); rec.LSN != 1 {
		t.Fatalf("lsn = %d", rec.LSN)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	records, _ := collect(t, dir)
	if len(records) != 1 || string(records[0].Payload) != "writer-still-usable" {
		t.Fatalf("records = %+v", records)
	}
}

func TestRuntimeLayoutSwitchUnderContinuousWrites(t *testing.T) {
	dir := t.TempDir()
	w := openTestWAL(t, dir, Options{SegmentBytes: 4096, Layout: LayoutV1})
	for i := 0; i < 20; i++ {
		mustAppend(t, w, []byte(fmt.Sprintf("pre-%d", i)))
	}

	const writers = 4
	const perWriter = 100
	errs := make(chan error, writers)
	var wg sync.WaitGroup
	for writer := 0; writer < writers; writer++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				_, err := w.Append([]byte(fmt.Sprintf("w%d-%d", id, i)))
				if err != nil {
					errs <- err
					return
				}
			}
		}(writer)
	}
	time.Sleep(2 * time.Millisecond)
	result, err := w.SwitchLayout(LayoutV2)
	if err != nil {
		t.Fatal(err)
	}
	if result.From != LayoutV1 || result.To != LayoutV2 {
		t.Fatalf("switch = %+v", result)
	}
	if result.Elapsed > 6*time.Second {
		t.Fatalf("switch took %s", result.Elapsed)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	records, info := collect(t, dir)
	if len(records) != 20+writers*perWriter {
		t.Fatalf("records = %d", len(records))
	}
	if info.SwitchRecords != 1 || info.LastLayout != LayoutV2 {
		t.Fatalf("info = %+v", info)
	}
	var sawV1, sawV2 bool
	for i, rec := range records {
		if rec.LSN != uint64(i+1) {
			t.Fatalf("record %d lsn = %d", i, rec.LSN)
		}
		sawV1 = sawV1 || rec.Layout == LayoutV1
		sawV2 = sawV2 || rec.Layout == LayoutV2
	}
	if !sawV1 || !sawV2 {
		t.Fatalf("expected both layouts, v1=%v v2=%v", sawV1, sawV2)
	}
}

func TestOpenUpgradePreservesHistory(t *testing.T) {
	dir := t.TempDir()
	w := openTestWAL(t, dir, Options{Layout: LayoutV1})
	for i := 0; i < 25; i++ {
		mustAppend(t, w, []byte(fmt.Sprintf("v1-%d", i)))
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	w = openTestWAL(t, dir, Options{Layout: LayoutV2})
	for i := 0; i < 25; i++ {
		mustAppend(t, w, []byte(fmt.Sprintf("v2-%d", i)))
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	records, info := collect(t, dir)
	if len(records) != 50 || info.SwitchRecords != 1 {
		t.Fatalf("records=%d info=%+v", len(records), info)
	}
	for i := 0; i < 25; i++ {
		if records[i].Layout != LayoutV1 || string(records[i].Payload) != fmt.Sprintf("v1-%d", i) {
			t.Fatalf("old record %d = %+v", i, records[i])
		}
		if records[i+25].Layout != LayoutV2 || string(records[i+25].Payload) != fmt.Sprintf("v2-%d", i) {
			t.Fatalf("new record %d = %+v", i+25, records[i+25])
		}
	}
}

func TestSwitchAtFullSegmentBoundary(t *testing.T) {
	dir := t.TempDir()
	payload := bytes.Repeat([]byte{'x'}, 100)
	w := openTestWAL(t, dir, Options{SegmentBytes: headerV1 + 100, Layout: LayoutV1})
	mustAppend(t, w, payload)
	result, err := w.SwitchLayout(LayoutV2)
	if err != nil {
		t.Fatal(err)
	}
	if result.From != LayoutV1 || result.To != LayoutV2 {
		t.Fatalf("switch = %+v", result)
	}
	if rec := mustAppend(t, w, payload); rec.LSN != 2 || rec.Layout != LayoutV2 {
		t.Fatalf("post-switch record = %+v", rec)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	segments, err := listSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(segments) < 3 {
		t.Fatalf("segments = %d, want switch and post-switch rotations", len(segments))
	}
	for i := 1; i < len(segments); i++ {
		if segments[i].base <= segments[i-1].base {
			t.Fatalf("segment bases are not increasing: %+v", segments)
		}
	}
	records, info := collect(t, dir)
	if len(records) != 2 || info.SwitchRecords != 1 || info.LastLSN != 2 {
		t.Fatalf("records=%d info=%+v", len(records), info)
	}

	w = openTestWAL(t, dir, Options{SegmentBytes: headerV1 + 100, Layout: LayoutV2})
	if rec := mustAppend(t, w, payload); rec.LSN != 3 {
		t.Fatalf("reopened lsn = %d", rec.LSN)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDamagedTailIsRepairedWithoutLosingAcknowledgedPrefix(t *testing.T) {
	dir := t.TempDir()
	w := openTestWAL(t, dir, Options{Layout: LayoutV2})
	for i := 0; i < 12; i++ {
		mustAppend(t, w, []byte(fmt.Sprintf("acked-%d", i)))
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	segments, err := listSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	path := segments[len(segments)-1].path
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	partial := make([]byte, 12)
	partial[0] = 'W'
	partial[1] = 'A'
	partial[2] = 'L'
	partial[3] = '2'
	if _, err := file.Write(partial); err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
	file.Close()

	w = openTestWAL(t, dir, Options{Layout: LayoutV2})
	if got := w.RecoveryInfo().TornTailBytes; got != int64(len(partial)) {
		t.Fatalf("torn tail = %d, want %d", got, len(partial))
	}
	rec := mustAppend(t, w, []byte("after-repair"))
	if rec.LSN != 13 {
		t.Fatalf("post-repair lsn = %d", rec.LSN)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	records, _ := collect(t, dir)
	if len(records) != 13 {
		t.Fatalf("records = %d", len(records))
	}
	for i := 0; i < 12; i++ {
		if string(records[i].Payload) != fmt.Sprintf("acked-%d", i) {
			t.Fatalf("acked record %d changed: %q", i, records[i].Payload)
		}
	}
}

func TestCorruptionBeforeLastSegmentIsFatal(t *testing.T) {
	dir := t.TempDir()
	w := openTestWAL(t, dir, Options{SegmentBytes: 512, Layout: LayoutV1})
	for i := 0; i < 10; i++ {
		mustAppend(t, w, bytes.Repeat([]byte{byte(i)}, 200))
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	segments, err := listSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(segments) < 2 {
		t.Fatal("test requires multiple segments")
	}
	file, err := os.OpenFile(segments[0].path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 1)
	if _, err := file.ReadAt(buf, headerV1+3); err != nil {
		t.Fatal(err)
	}
	buf[0] ^= 0xff
	if _, err := file.WriteAt(buf, headerV1+3); err != nil {
		t.Fatal(err)
	}
	file.Close()
	if _, err := Replay(dir, nil); err == nil {
		t.Fatal("expected replay to reject mid-log corruption")
	}
}

func TestCorruptLastRecordIsFatalNotSilentlyTruncated(t *testing.T) {
	dir := t.TempDir()
	w := openTestWAL(t, dir, Options{Layout: LayoutV2})
	for i := 0; i < 5; i++ {
		mustAppend(t, w, []byte(fmt.Sprintf("record-%d", i)))
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	segments, err := listSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	path := segments[len(segments)-1].path
	originalSize := segments[len(segments)-1].size
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 1)
	if _, err := file.ReadAt(buf, headerV2+2); err != nil {
		t.Fatal(err)
	}
	buf[0] ^= 0xff
	if _, err := file.WriteAt(buf, headerV2+2); err != nil {
		t.Fatal(err)
	}
	file.Close()

	if _, err := Replay(dir, nil); err == nil {
		t.Fatal("expected replay to reject corrupt committed record")
	}
	if _, err := Open(dir, Options{Layout: LayoutV2}); err == nil {
		t.Fatal("expected open to fail instead of truncating committed data")
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != originalSize {
		t.Fatalf("corrupt data was modified: size=%d want=%d", info.Size(), originalSize)
	}
}

func TestAbruptAckHelper(t *testing.T) {
	dir := os.Getenv("WAL_ABRUPT_DIR")
	if dir == "" {
		return
	}
	w, err := Open(dir, Options{Layout: LayoutV1, SegmentBytes: 2048})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 32; i++ {
		if _, err := w.Append([]byte(fmt.Sprintf("ack-%02d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.SwitchLayout(LayoutV2); err != nil {
		t.Fatal(err)
	}
	for i := 32; i < 64; i++ {
		if _, err := w.Append([]byte(fmt.Sprintf("ack-%02d", i))); err != nil {
			t.Fatal(err)
		}
	}
	os.Exit(0)
}

func TestAcknowledgedWritesSurviveAbruptExit(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a subprocess")
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestAbruptAckHelper$")
	cmd.Env = append(os.Environ(), "WAL_ABRUPT_DIR="+dir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("helper: %v\n%s", err, out)
	}
	records, info := collect(t, dir)
	if len(records) != 64 || info.LastLSN != 64 || info.SwitchRecords != 1 ||
		info.LastLayout != LayoutV2 {
		t.Fatalf("records=%d info=%+v", len(records), info)
	}
	for i, rec := range records {
		if string(rec.Payload) != fmt.Sprintf("ack-%02d", i) {
			t.Fatalf("record %d = %q", i, rec.Payload)
		}
		wantLayout := LayoutV1
		if i >= 32 {
			wantLayout = LayoutV2
		}
		if rec.Layout != wantLayout {
			t.Fatalf("record %d layout = %s, want %s", i, rec.Layout, wantLayout)
		}
	}
	segments, err := listSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(segments) == 0 || segments[0].path == "" {
		t.Fatal("missing segments")
	}
}

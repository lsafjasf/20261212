package wal

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func testPayload(index, size int) []byte {
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte(index*31 + i*7 + (i >> 3))
	}
	payload[0] = byte(RecordV2)
	return payload
}

func testHeader(index int, format byte, payload []byte) Header {
	return Header{
		FormatVersion: format,
		RecordVersion: RecordV2,
		Flags:         FlagCommitted,
		Epoch:         1,
		LSN:           uint64(index + 1),
		BatchID:       100,
		Sequence:      uint32(index),
		DataLength:    uint32(len(payload)),
	}
}

func buildMixedLog(tb testing.TB, count, payloadSize, v1Every int) ([]byte, []int64, [][]byte) {
	tb.Helper()
	var data bytes.Buffer
	offsets := make([]int64, count)
	payloads := make([][]byte, count)
	for i := 0; i < count; i++ {
		payload := testPayload(i, payloadSize)
		payloads[i] = payload
		format := FormatV2
		if v1Every > 0 && i%v1Every == 0 {
			format = FormatV1
		}
		frame, err := EncodeFrame(testHeader(i, format, payload), payload)
		if err != nil {
			tb.Fatalf("encode frame %d: %v", i, err)
		}
		offsets[i] = int64(data.Len())
		if _, err := data.Write(frame); err != nil {
			tb.Fatalf("write frame %d: %v", i, err)
		}
	}
	return data.Bytes(), offsets, payloads
}

func TestRoundTripMixedVersions(t *testing.T) {
	data, _, payloads := buildMixedLog(t, 24, 64, 5)
	result := ScanBytes(data)
	if len(result.Corruptions) != 0 {
		t.Fatalf("unexpected corruptions: %+v", result.Corruptions)
	}
	if len(result.Blocks) != 24 {
		t.Fatalf("blocks = %d, want 24", len(result.Blocks))
	}
	if result.FormatCounts[FormatV1] != 5 || result.FormatCounts[FormatV2] != 19 {
		t.Fatalf("format counts = %+v", result.FormatCounts)
	}
	recovery := RecoverBytes(data)
	if len(recovery.Transactions) != 24 {
		t.Fatalf("transactions = %d, want 24", len(recovery.Transactions))
	}
	for i, tx := range recovery.Transactions {
		if !bytes.Equal(tx.Payload, payloads[i]) {
			t.Fatalf("payload mismatch at transaction %d", i)
		}
		if tx.LSN != uint64(i+1) {
			t.Fatalf("LSN at %d = %d", i, tx.LSN)
		}
	}
}

func TestSingleBlockCorruptionIsolationAndLocation(t *testing.T) {
	data, offsets, payloads := buildMixedLog(t, 32, 128, 8)
	target := 11
	data[offsets[target]+HeaderSize] ^= 0xff

	result := ScanBytes(data)
	if len(result.Corruptions) != 1 {
		t.Fatalf("corruptions = %d, want 1: %+v", len(result.Corruptions), result.Corruptions)
	}
	corruption := result.Corruptions[0]
	if corruption.Offset != offsets[target] {
		t.Fatalf("corruption offset = %d, want %d", corruption.Offset, offsets[target])
	}
	if corruption.Index != target || corruption.Reason != "checksum-mismatch" {
		t.Fatalf("bad corruption coordinate: %+v", corruption)
	}
	if len(result.Blocks) != 31 {
		t.Fatalf("healthy blocks = %d, want 31", len(result.Blocks))
	}
	recovery := RecoverBytes(data)
	if len(recovery.Transactions) != 31 {
		t.Fatalf("recovered = %d, want 31", len(recovery.Transactions))
	}
	for _, tx := range recovery.Transactions {
		i := int(tx.LSN - 1)
		if i == target {
			t.Fatalf("corrupt transaction %d was recovered", target)
		}
		if !bytes.Equal(tx.Payload, payloads[i]) {
			t.Fatalf("healthy payload changed at %d", i)
		}
	}
}

func TestCorruptLastZeroedFrameLocated(t *testing.T) {
	data, offsets, _ := buildMixedLog(t, 8, 32, 0)
	last := int(offsets[7])
	for i := range data[last:] {
		data[last+i] = 0
	}
	result := ScanBytes(data)
	if len(result.Corruptions) != 1 {
		t.Fatalf("corruptions = %d, want 1", len(result.Corruptions))
	}
	if result.Corruptions[0].Offset != int64(last) {
		t.Fatalf("offset = %d, want %d", result.Corruptions[0].Offset, last)
	}
	if len(result.Blocks) != 7 {
		t.Fatalf("blocks = %d, want 7", len(result.Blocks))
	}
}

func TestScanReaderAtMatchesScanBytes(t *testing.T) {
	data, _, _ := buildMixedLog(t, 12, 96, 4)
	fileResult := ScanBytes(data)
	readerResult, err := ScanReaderAt(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if len(readerResult.Blocks) != len(fileResult.Blocks) || len(readerResult.Corruptions) != len(fileResult.Corruptions) {
		t.Fatalf("reader scan mismatch: blocks %d/%d corruptions %d/%d",
			len(readerResult.Blocks), len(fileResult.Blocks),
			len(readerResult.Corruptions), len(fileResult.Corruptions))
	}
}

func TestReplaceCorruptBlockInPlaceWithNewFormat(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.log")
	data, offsets, payloads := buildMixedLog(t, 16, 64, 4)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	target := 0
	originalSize := int64(len(data))
	data[offsets[target]+HeaderSize] ^= 0xff
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}

	before, err := ScanFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(before.Corruptions) != 1 || before.FormatCounts[FormatV1] != 3 {
		t.Fatalf("pre-repair scan=%+v counts=%+v", before.Corruptions, before.FormatCounts)
	}

	replacementHeader := testHeader(target, FormatV2, payloads[target])
	if err := ReplaceFrameFile(path, before.Corruptions[0].Offset, replacementHeader, payloads[target]); err != nil {
		t.Fatalf("replace: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != originalSize {
		t.Fatalf("file size changed: %d != %d", info.Size(), originalSize)
	}

	after, err := RecoverFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(after.Corruptions) != 0 {
		t.Fatalf("remaining corruptions: %+v", after.Corruptions)
	}
	if len(after.Transactions) != 16 {
		t.Fatalf("recovered %d transactions", len(after.Transactions))
	}
	if after.Transactions[0].FormatVersion != FormatV2 {
		t.Fatalf("replacement format = %d, want V2", after.Transactions[0].FormatVersion)
	}
	if after.Scan.FormatCounts[FormatV1] != 3 || after.Scan.FormatCounts[FormatV2] != 13 {
		t.Fatalf("post-repair counts = %+v", after.Scan.FormatCounts)
	}
	for i, tx := range after.Transactions {
		if !bytes.Equal(tx.Payload, payloads[i]) {
			t.Fatalf("payload mismatch after replacement at %d", i)
		}
	}

	wrongPayload := make([]byte, 65)
	err = ReplaceFrameFile(path, offsets[1], testHeader(1, FormatV2, wrongPayload), wrongPayload)
	if err == nil {
		t.Fatal("expected length mismatch error")
	}
}

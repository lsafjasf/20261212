package main

import (
	"bytes"
	"testing"

	"walcheck/wal"
)

func benchmarkFramedData(b *testing.B) []byte {
	b.Helper()
	count, payloadSize, every := 32768, 2048, 4096
	var data bytes.Buffer
	for i := 0; i < count; i++ {
		format := formatVersionForIndex(i, every)
		payload := makePayload(i, payloadSize, recordVersionForFormat(format))
		header := wal.Header{
			FormatVersion: format,
			RecordVersion: recordVersionForFormat(format),
			Flags:         wal.FlagCommitted,
			LSN:           uint64(i + 1),
			BatchID:       1,
			Sequence:      uint32(i),
			DataLength:    uint32(payloadSize),
		}
		frame, err := wal.EncodeFrame(header, payload)
		if err != nil {
			b.Fatal(err)
		}
		data.Write(frame)
	}
	return data.Bytes()
}

func BenchmarkReplayFramed2K(b *testing.B) {
	data := benchmarkFramedData(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if got := replayFramed(data); got != 32768 {
			b.Fatalf("records = %d", got)
		}
	}
}

func BenchmarkReplayBaseline2K(b *testing.B) {
	data := buildBaseline(32768, 2048)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if got := replayBaseline(data); got != 32768 {
			b.Fatalf("records = %d", got)
		}
	}
}

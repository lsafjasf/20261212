package wal

import (
	"hash/crc32"
	"testing"
)

func BenchmarkScanBytesMixed2K(b *testing.B) {
	data, _, _ := buildMixedLog(b, 32768, 2048, 4096)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		result := ScanBytes(data)
		if len(result.Blocks) != 32768 || len(result.Corruptions) != 0 {
			b.Fatalf("bad scan: blocks=%d corruptions=%d", len(result.Blocks), len(result.Corruptions))
		}
	}
}

func BenchmarkRecoverReplayMixed2K(b *testing.B) {
	data, _, _ := buildMixedLog(b, 32768, 2048, 4096)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		store := NewMemoryStore()
		scan := ReplayBytes(data, store)
		if len(store.Records) != 32768 || len(scan.Corruptions) != 0 {
			b.Fatalf("bad replay: records=%d corruptions=%d", len(store.Records), len(scan.Corruptions))
		}
	}
}

func BenchmarkCRC2K(b *testing.B) {
	payload := make([]byte, 2048)
	frame := make([]byte, HeaderSize+len(payload))
	for i := range frame {
		frame[i] = byte(i)
	}
	table := crc32.MakeTable(crc32.Castagnoli)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = crc32.Checksum(frame, table)
	}
}

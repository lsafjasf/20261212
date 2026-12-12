package counterstore

import (
	"bytes"
	"testing"
)

func TestRecordCodecRoundTripAndCRCDetection(t *testing.T) {
	record := Record{Seq: 42, Key: "concurrent-000123-键", Delta: -7}
	frame := encodeRecord(record)
	decoded, next, err := decodeRecord(frame, 0)
	if err != nil {
		t.Fatalf("decode record: %v", err)
	}
	if next != len(frame) || decoded != record {
		t.Fatalf("round trip mismatch: decoded=%+v next=%d frame=%d", decoded, next, len(frame))
	}

	corrupt := append([]byte(nil), frame...)
	corrupt[len(corrupt)-1] ^= 0xff
	if _, _, err := decodeRecord(corrupt, 0); err == nil {
		t.Fatal("expected CRC error for corrupted key")
	}

	truncated := frame[:len(frame)-3]
	if _, _, err := decodeRecord(truncated, 0); err == nil {
		t.Fatal("expected short-frame error")
	}
}

func TestFragmentHeaderCRC(t *testing.T) {
	header := FragmentHeader{
		Kind:        kindCompacted,
		Flags:       defaultFlags,
		ID:          99,
		CreatedNano: 123456789,
		MinSeq:      1,
		MaxSeq:      987654,
		RecordCount: 42,
	}
	encoded := encodeFragmentHeader(header)
	decoded, err := decodeFragmentHeader(encoded[:])
	if err != nil {
		t.Fatalf("decode header: %v", err)
	}
	if decoded != header {
		t.Fatalf("header mismatch: %+v != %+v", decoded, header)
	}

	corrupt := encoded
	corrupt[20] ^= 0x01
	if _, err := decodeFragmentHeader(corrupt[:]); err == nil {
		t.Fatal("expected fragment header CRC error")
	}
}

func TestRecordFramesAreSelfDelimiting(t *testing.T) {
	records := []Record{
		{Seq: 1, Key: "a", Delta: 1},
		{Seq: 2, Key: "bench-hot", Delta: 2},
		{Seq: 3, Key: "setup-0000", Delta: -3},
	}
	var stream bytes.Buffer
	for _, record := range records {
		stream.Write(encodeRecord(record))
	}
	data := stream.Bytes()
	offset := 0
	for index, expected := range records {
		actual, next, err := decodeRecord(data, offset)
		if err != nil {
			t.Fatalf("record %d: %v", index, err)
		}
		if actual != expected {
			t.Fatalf("record %d mismatch: %+v", index, actual)
		}
		offset = next
	}
	if offset != len(data) {
		t.Fatalf("trailing bytes: offset=%d total=%d", offset, len(data))
	}
}

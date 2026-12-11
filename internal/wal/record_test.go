package wal

import (
	"bytes"
	"errors"
	"testing"
)

func TestFrameRoundTrip(t *testing.T) {
	payload := bytes.Repeat([]byte("wal-tier-"), 32)
	frame, err := encodeFrame(nil, Record{SegmentID: 7, Seq: 42, Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	rec, consumed, err := ReadFrame(bytes.NewReader(frame))
	if err != nil {
		t.Fatal(err)
	}
	if consumed != len(frame) {
		t.Fatalf("consumed=%d want %d", consumed, len(frame))
	}
	if rec.SegmentID != 7 || rec.Seq != 42 || !bytes.Equal(rec.Payload, payload) {
		t.Fatalf("decoded record mismatch: %+v", rec)
	}
}

func TestFrameCorruptCRCReturnsChecksum(t *testing.T) {
	frame, err := encodeFrame(nil, Record{SegmentID: 1, Seq: 1, Payload: []byte("abc")})
	if err != nil {
		t.Fatal(err)
	}
	frame[frameHeaderSize+1] ^= 0xff
	_, _, err = ReadFrame(bytes.NewReader(frame))
	if !errors.Is(err, ErrChecksum) {
		t.Fatalf("want ErrChecksum, got %v", err)
	}
}

func TestScanFramesTruncatedTail(t *testing.T) {
	complete, err := encodeFrame(nil, Record{SegmentID: 2, Seq: 0, Payload: []byte("complete")})
	if err != nil {
		t.Fatal(err)
	}
	partial := append(append([]byte{}, complete...), make([]byte, 12)...)
	result, err := ScanFrames(bytes.NewReader(partial))
	if err != nil {
		t.Fatal(err)
	}
	if !result.PartialTail {
		t.Fatal("expected partial tail")
	}
	if len(result.Records) != 1 || result.Records[0].Seq != 0 {
		t.Fatalf("unexpected records: %+v", result.Records)
	}
	if result.ValidEnd != int64(len(complete)) {
		t.Fatalf("ValidEnd=%d want %d", result.ValidEnd, len(complete))
	}
}

func TestScanFramesRejectsBadMagic(t *testing.T) {
	frame, err := encodeFrame(nil, Record{SegmentID: 1, Seq: 1, Payload: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	frame[0] ^= 0x01
	_, err = ScanFrames(bytes.NewReader(frame))
	if err == nil {
		t.Fatal("expected bad magic error")
	}
}

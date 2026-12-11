package frame

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestRoundTripWithChecksum(t *testing.T) {
	payload := []byte("hello adaptive buffer world")
	var buf bytes.Buffer
	buf.Write(EncodeFrame(nil, FlagEOF|FlagChecksum, PriorityHigh, payload))

	hdr, err := ReadHeader(&buf)
	if err != nil {
		t.Fatalf("header: %v", err)
	}
	if !hdr.EOF() || !hdr.Checksum() || hdr.Priority != PriorityHigh {
		t.Fatalf("unexpected header: %+v", hdr)
	}
	got, err := ReadPayload(&buf, hdr, nil)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("payload: %v %q", err, got)
	}
}

func TestTruncatedHeaderAndPayload(t *testing.T) {
	raw := EncodeFrame(nil, FlagEOF, PriorityHigh, make([]byte, 128))

	if _, err := ReadHeader(bytes.NewReader(raw[:3])); !errors.Is(err, ErrTruncated) {
		t.Fatalf("header truncation: got %v want ErrTruncated", err)
	}
	hdr, err := ReadHeader(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ReadPayload(io.MultiReader(
		bytes.NewReader(raw[HeaderSize:HeaderSize+10]),
		bytes.NewReader(nil)), hdr, nil); !errors.Is(err, ErrTruncated) {
		t.Fatalf("payload truncation: got %v want ErrTruncated", err)
	}
}

func TestBadMagicAndChecksum(t *testing.T) {
	raw := EncodeFrame(nil, FlagEOF|FlagChecksum, PriorityHigh, []byte("abc"))
	raw[0] ^= 0xFF
	if _, err := ReadHeader(bytes.NewReader(raw)); !errors.Is(err, ErrBadMagic) {
		t.Fatalf("magic: %v", err)
	}

	raw = EncodeFrame(nil, FlagEOF|FlagChecksum, PriorityHigh, []byte("abc"))
	raw[len(raw)-1] ^= 0xFF
	hdr, err := ReadHeader(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ReadPayload(bytes.NewReader(raw[HeaderSize:]), hdr, nil); !errors.Is(err, ErrBadChecksum) {
		t.Fatalf("checksum: %v", err)
	}
}

func TestOversizeHeaderRejected(t *testing.T) {
	raw := AppendHeader(nil, FlagEOF, PriorityHigh, MaxPayload+1)
	if _, err := ReadHeader(bytes.NewReader(raw)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversize: %v", err)
	}
}

package protocol

import (
	"testing"

	"stackbudget/internal/budget"
)

func TestRequestRoundTrip(t *testing.T) {
	want := Request{
		Opcode:   OpWork,
		Priority: budget.Low,
		Class:    budget.Deep,
		WorkUS:   1234,
		Depth:    42,
		ID:       0x1020304050607080,
	}
	var frame [FrameSize]byte
	if err := want.Encode(frame[:]); err != nil {
		t.Fatal(err)
	}
	got, err := DecodeRequest(frame[:])
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("got %#v want %#v", got, want)
	}
}

func TestResponseRoundTrip(t *testing.T) {
	want := Response{
		Status:     StatusTimeout,
		Priority:   budget.High,
		Class:      budget.Standard,
		ID:         99,
		LatencyNS:  123456789,
		LeaseBytes: uint32(budget.StandardBytes),
	}
	var frame [FrameSize]byte
	if err := want.Encode(frame[:]); err != nil {
		t.Fatal(err)
	}
	got, err := DecodeResponse(frame[:])
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("got %#v want %#v", got, want)
	}
}

func TestRejectInvalidFrame(t *testing.T) {
	frame := make([]byte, FrameSize)
	if _, err := DecodeRequest(frame); err == nil {
		t.Fatal("accepted frame with bad magic")
	}
}

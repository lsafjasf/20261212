package planfile

import (
	"crypto/sha256"
	"errors"
	"path/filepath"
	"testing"
)

func sampleHeader(count int64) Header {
	h := Header{Count: count, WindowStart: 1, WindowEnd: count + 1, WatermarkUnixNano: 99}
	h.PolicyHash[0] = 0xAB
	return h
}

func TestBitmapRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "window.plan")
	h := sampleHeader(1001)

	wh := sha256.New()
	w, err := Create(path, h, wh)
	if err != nil {
		t.Fatal(err)
	}
	want := make([]bool, 1001)
	for i := range want {
		want[i] = i%3 == 0
		if err := w.Append(want[i]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.Close(); err != nil {
		t.Fatal(err)
	}

	rh := sha256.New()
	r, err := Open(path, h, rh)
	if err != nil {
		t.Fatal(err)
	}
	for i, bit := range want {
		got, err := r.Next()
		if err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
		if got != bit {
			t.Fatalf("message %d: got %v want %v", i, got, bit)
		}
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if fmtHash(wh) != fmtHash(rh) {
		t.Fatal("write and read plan digests differ")
	}
}

func TestOpenRejectsHeaderMismatch(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "window.plan")
	h := sampleHeader(10)
	w, err := Create(path, h, sha256.New())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		_ = w.Append(i%2 == 0)
	}
	if _, err := w.Close(); err != nil {
		t.Fatal(err)
	}
	mutated := h
	mutated.WindowEnd = 99
	if _, err := Open(path, mutated, sha256.New()); !errors.Is(err, ErrPlanMismatch) {
		t.Fatalf("want ErrPlanMismatch, got %v", err)
	}
}

func fmtHash(h interface{ Sum([]byte) []byte }) string {
	return string(h.Sum(nil))
}

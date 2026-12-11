package executor

import (
	"testing"
	"time"
)

func TestLatencyHistogramPercentiles(t *testing.T) {
	var h latencyHistogram
	for i := 0; i < 99; i++ {
		h.observe(10 * time.Millisecond)
	}
	h.observe(200 * time.Millisecond)

	if got := h.percentile(0.50); got != 11*time.Millisecond {
		t.Fatalf("p50 = %v, want the 10ms bucket upper bound", got)
	}
	if got := h.percentile(0.99); got > 11*time.Millisecond {
		t.Fatalf("p99 = %v, want the 10ms bucket", got)
	}
	if got := time.Duration(h.max.Load()); got != 200*time.Millisecond {
		t.Fatalf("max = %v, want 200ms", got)
	}
	if got := h.average(); got != 11900*time.Microsecond {
		t.Fatalf("average = %v, want 11.9ms", got)
	}
}

func TestLatencyHistogramOverflowUsesExactMax(t *testing.T) {
	var h latencyHistogram
	h.observe(5 * time.Second)
	if got := h.percentile(1); got != 5*time.Second {
		t.Fatalf("overflow percentile = %v, want exact max 5s", got)
	}
}

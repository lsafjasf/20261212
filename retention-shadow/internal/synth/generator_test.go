package synth

import (
	"testing"

	"retention-shadow/internal/retention"
)

func TestGeneratorIsDeterministic(t *testing.T) {
	window := retention.Window{ID: "w", StartSequence: 1, EndSequence: 10_001, WatermarkUnixNano: 1_797_033_600_000_000_000}
	a := NewGenerator(window, 7_776_000)
	b := NewGenerator(window, 7_776_000)
	for seq := window.StartSequence; seq < window.EndSequence; seq += 37 {
		if a.Message(seq) != b.Message(seq) {
			t.Fatalf("sequence %d generated different messages across generators", seq)
		}
	}
}

func TestStreamCoversWholeWindow(t *testing.T) {
	window := retention.Window{ID: "w", StartSequence: 5, EndSequence: 105, WatermarkUnixNano: 1_797_033_600_000_000_000}
	g := NewGenerator(window, 7_776_000)
	var seen int64
	last := int64(4)
	g.Stream(func(m retention.Message) bool {
		if m.Sequence != last+1 {
			t.Fatalf("out-of-order sequence %d after %d", m.Sequence, last)
		}
		last = m.Sequence
		seen++
		return true
	})
	if seen != window.Count() {
		t.Fatalf("streamed %d messages, want %d", seen, window.Count())
	}
}

package rangefilter

import "testing"

func TestRangeFilterInRangeAndLookup(t *testing.T) {
	engine := loadFixtureEngine(t, 8_000, 4, 0.02)
	filter := NewRangeFilter(engine.Segments(), engine.Budget())

	existing := "0000000000001000"
	if !filter.InRange(existing) {
		t.Fatal("existing boundary key should be in a segment range")
	}
	result := filter.Lookup(existing)
	if !result.Found {
		t.Fatalf("RangeFilter.Lookup(%s) = %+v", existing, result)
	}

	absent := "0000000000001001"
	if filter.InRange(absent) {
		result := filter.Lookup(absent)
		if result.Found {
			t.Fatalf("absent key unexpectedly found: %+v", result)
		}
	}

	if filter.InRange("zzzzzzzzzzzzzzzz") {
		t.Fatal("key outside all segment ranges should be rejected by interval gate")
	}
}

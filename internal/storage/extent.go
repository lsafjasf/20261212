package storage

import "sort"

// Extent describes a contiguous, non-overlapping logical range of a volume.
// Legacy extents keep the historical alignment recorded at write time, which
// may not be a multiple of BlockSize and therefore cannot use the fast path.
type Extent struct {
	Offset    int64
	Length    int64
	Alignment int64
}

// End returns the exclusive end offset of the extent.
func (e Extent) End() int64 { return e.Offset + e.Length }

// ExtentTable is an immutable-on-replace sorted index of a volume's layout.
type ExtentTable struct {
	extents []Extent
}

// NewExtentTable validates and indexes a set of extents. Extents must be
// sorted, non-overlapping and cover every byte once.
func NewExtentTable(extents []Extent) (*ExtentTable, error) {
	copied := make([]Extent, len(extents))
	copy(copied, extents)
	sort.Slice(copied, func(i, j int) bool { return copied[i].Offset < copied[j].Offset })
	var expected int64
	for _, extent := range copied {
		if extent.Offset != expected || extent.Length <= 0 || extent.Alignment <= 0 {
			return nil, ErrBadLayout
		}
		expected = extent.End()
	}
	return &ExtentTable{extents: copied}, nil
}

// Size is the total logical size covered by the table.
func (t *ExtentTable) Size() int64 {
	if len(t.extents) == 0 {
		return 0
	}
	return t.extents[len(t.extents)-1].End()
}

// RangeAligned reports whether every extent overlapping the half-open range
// [off, off+length) follows the BlockSize convention. A range that crosses an
// extent boundary or leaves the table is considered unsupported.
func (t *ExtentTable) RangeAligned(off, length int64) bool {
	if !Aligned(off, length) {
		return false
	}
	end := off + length
	idx := sort.Search(len(t.extents), func(i int) bool {
		return t.extents[i].End() > off
	})
	if idx == len(t.extents) {
		return false
	}
	extent := t.extents[idx]
	if extent.Offset != off || extent.End() != end {
		return false
	}
	return extent.Alignment%BlockSize == 0
}

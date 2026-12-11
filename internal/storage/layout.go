package storage

// LegacyAlignment is the historical 512-byte convention used by old extents.
const LegacyAlignment = int64(512)

// BuildMixedExtents splits a BlockSize-aligned volume into alternating
// modern (4 KiB) and legacy (512-byte) extents. Every extent starts on a
// BlockSize boundary, but legacy extents declare an alignment the fast path
// rejects. Extent lengths remain BlockSize multiples so both read paths can
// return identical bytes for the same logical range.
func BuildMixedExtents(size, modernExtents, legacyExtents int64) ([]Extent, error) {
	total := modernExtents + legacyExtents
	if total <= 0 || size%BlockSize != 0 {
		return nil, ErrBadLayout
	}
	base := size / total
	base = (base / BlockSize) * BlockSize
	if base <= 0 {
		return nil, ErrBadLayout
	}
	extents := make([]Extent, 0, total)
	var offset int64
	for i := int64(0); i < total; i++ {
		length := base
		if i == total-1 {
			length = size - offset
		}
		alignment := int64(BlockSize)
		if i%2 == 1 {
			alignment = LegacyAlignment
		}
		extents = append(extents, Extent{
			Offset:    offset,
			Length:    length,
			Alignment: alignment,
		})
		offset += length
	}
	if offset != size {
		return nil, ErrBadLayout
	}
	return extents, nil
}

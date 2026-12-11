package lsm

// Version is an immutable set of committed segments. Readers pin the pointer
// for one lookup; publication replaces the atomic pointer instead of mutating
// a version that readers may already be traversing.
type Version struct {
	id       uint64
	segments []*SegmentMeta
	byID     map[uint64]*SegmentMeta
}

func NewVersion(id uint64, metas []SegmentMeta) *Version {
	v := &Version{id: id, byID: make(map[uint64]*SegmentMeta, len(metas))}
	v.segments = make([]*SegmentMeta, len(metas))
	for i := range metas {
		meta := metas[i]
		v.segments[i] = &meta
		v.byID[meta.ID] = v.segments[i]
	}
	return v
}

func (v *Version) ID() uint64 { return v.id }

func (v *Version) Segments() []*SegmentMeta { return v.segments }

func (v *Version) Get(id uint64) (*SegmentMeta, bool) {
	m, ok := v.byID[id]
	return m, ok
}

func (v *Version) WithAdded(id uint64, meta SegmentMeta) *Version {
	next := &Version{id: id, byID: make(map[uint64]*SegmentMeta, len(v.byID)+1)}
	next.segments = make([]*SegmentMeta, 0, len(v.segments)+1)
	for _, m := range v.segments {
		next.segments = append(next.segments, m)
		next.byID[m.ID] = m
	}
	mp := meta
	next.segments = append(next.segments, &mp)
	next.byID[meta.ID] = &mp
	return next
}

func (v *Version) WithReplaced(id uint64, removed map[uint64]struct{}, added []SegmentMeta) *Version {
	next := &Version{id: id, byID: make(map[uint64]*SegmentMeta, len(v.byID)+len(added))}
	next.segments = make([]*SegmentMeta, 0, len(v.segments)-len(removed)+len(added))
	for _, m := range v.segments {
		if _, ok := removed[m.ID]; ok {
			continue
		}
		next.segments = append(next.segments, m)
		next.byID[m.ID] = m
	}
	for i := range added {
		mp := added[i]
		next.segments = append(next.segments, &mp)
		next.byID[mp.ID] = &mp
	}
	return next
}

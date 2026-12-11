package rangefilter

import "sync/atomic"

type rangeSnapshot struct {
	items []*Segment
}

type RangeFilter struct {
	snapshot atomic.Pointer[rangeSnapshot]
}

func NewRangeFilter(segments []*Segment, _ Budget) *RangeFilter {
	filter := &RangeFilter{}
	filter.ReplaceSegments(segments)
	return filter
}

func (filter *RangeFilter) ReplaceSegments(segments []*Segment) {
	items := append([]*Segment(nil), segments...)
	filter.snapshot.Store(&rangeSnapshot{items: items})
}

func (filter *RangeFilter) Segments() []*Segment {
	snapshot := filter.snapshot.Load()
	if snapshot == nil {
		return nil
	}
	return snapshot.items
}

func (filter *RangeFilter) InRange(key string) bool {
	for _, segment := range filter.Segments() {
		if key >= segment.MinKey() && key <= segment.MaxKey() {
			return true
		}
	}
	return false
}

func (filter *RangeFilter) Lookup(key string) LookupResult {
	for _, segment := range filter.Segments() {
		if key < segment.MinKey() || key > segment.MaxKey() {
			continue
		}
		return segment.Lookup(key)
	}
	return LookupResult{RangeRejected: true}
}

func (filter *RangeFilter) ScanAll(visit func(Entry) bool) {
	for _, segment := range filter.Segments() {
		for _, entry := range segment.Entries() {
			if !visit(entry) {
				return
			}
		}
	}
}

func (filter *RangeFilter) ScanRange(minKey, maxKey string, visit func(Entry) bool) {
	for _, segment := range filter.Segments() {
		if segment.MaxKey() < minKey || segment.MinKey() > maxKey {
			continue
		}
		entries := segment.Entries()
		start := 0
		for start < len(entries) && entries[start].Key < minKey {
			start++
		}
		for index := start; index < len(entries); index++ {
			entry := entries[index]
			if entry.Key > maxKey {
				return
			}
			if !visit(entry) {
				return
			}
		}
	}
}

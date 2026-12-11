package rangefilter

import (
	"sort"
	"sync/atomic"
)

type Entry struct {
	Key     string
	Value   []byte
	Deleted bool
}

type LookupResult struct {
	Entry          Entry
	Found          bool
	RangeRejected  bool
	FilterNegative bool
	BloomPositive  bool
	FalsePositive  bool
	SegmentID      int
	Generation     uint64
}

type FilterState struct {
	Generation uint64
	Budget     Budget
	Bloom      *Bloom
}

type Segment struct {
	id      int
	minKey  string
	maxKey  string
	entries []Entry
	filter  atomic.Pointer[FilterState]
}

func newSegment(id int, entries []Entry, budget Budget) (*Segment, error) {
	if len(entries) == 0 {
		return nil, ErrEmptySegment
	}

	sortedEntries := append([]Entry(nil), entries...)
	sort.SliceStable(sortedEntries, func(i, j int) bool {
		return sortedEntries[i].Key < sortedEntries[j].Key
	})

	plan, err := PlanParameters(len(sortedEntries), budget.TargetFPR, budget.MemoryLimitBytes, 1)
	if err != nil {
		return nil, err
	}
	bloom := NewBloomWithParameters(len(sortedEntries), int(plan.BitCount), plan.HashCount)
	for index := range sortedEntries {
		bloom.Add([]byte(sortedEntries[index].Key))
	}

	segment := &Segment{
		id:      id,
		minKey:  sortedEntries[0].Key,
		maxKey:  sortedEntries[len(sortedEntries)-1].Key,
		entries: sortedEntries,
	}
	segment.filter.Store(&FilterState{
		Generation: budget.Generation,
		Budget:     budget,
		Bloom:      bloom,
	})
	return segment, nil
}

func (segment *Segment) ID() int {
	return segment.id
}

func (segment *Segment) MinKey() string {
	return segment.minKey
}

func (segment *Segment) MaxKey() string {
	return segment.maxKey
}

func (segment *Segment) Len() int {
	return len(segment.entries)
}

func (segment *Segment) KeyAt(index int) string {
	return segment.entries[index].Key
}

func (segment *Segment) Entries() []Entry {
	return segment.entries
}

func (segment *Segment) CurrentFilter() *FilterState {
	return segment.filter.Load()
}

func (segment *Segment) storeFilter(state *FilterState) {
	segment.filter.Store(state)
}

func (segment *Segment) FilterMemoryBytes() int {
	state := segment.filter.Load()
	if state == nil || state.Bloom == nil {
		return filterHeaderBytes
	}
	return state.Bloom.MemoryBytes() + filterHeaderBytes
}

func (segment *Segment) Lookup(key string) LookupResult {
	state := segment.filter.Load()
	result := LookupResult{SegmentID: segment.id}
	if state != nil {
		result.Generation = state.Generation
	}

	if key < segment.minKey || key > segment.maxKey {
		result.RangeRejected = true
		return result
	}

	if state == nil || state.Bloom == nil || !state.Bloom.Contains([]byte(key)) {
		result.FilterNegative = true
		return result
	}

	result.BloomPositive = true
	index := sort.Search(len(segment.entries), func(candidate int) bool {
		return segment.entries[candidate].Key >= key
	})
	if index < len(segment.entries) && segment.entries[index].Key == key {
		result.Entry = segment.entries[index]
		result.Found = !segment.entries[index].Deleted
		return result
	}

	result.FalsePositive = true
	return result
}

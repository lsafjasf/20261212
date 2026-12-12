package lsm

import (
	"bytes"
	"sort"
)

type Kind uint8

const (
	KindPut    Kind = 1
	KindDelete Kind = 2
)

// Entry is one versioned mutation. Within a sorted stream entries are ordered by
// (key ascending, seq descending), so the first eligible record for a key at a
// snapshot sequence is exactly its winning version.
type Entry struct {
	Key   []byte
	Value []byte
	Seq   uint64
	Kind  Kind
}

func cloneEntry(src Entry) Entry {
	return Entry{
		Key:   append([]byte(nil), src.Key...),
		Value: append([]byte(nil), src.Value...),
		Seq:   src.Seq,
		Kind:  src.Kind,
	}
}

// entryLess orders by key ascending and, for equal keys, seq descending.
func entryLess(a, b Entry) bool {
	if cmp := bytes.Compare(a.Key, b.Key); cmp != 0 {
		return cmp < 0
	}
	return a.Seq > b.Seq
}

// sortEntries sorts a materialised slice using the same order as the merge
// iterator. The slices handled here are bounded by one memtable generation.
func sortEntries(entries []Entry) {
	sort.Slice(entries, func(i, j int) bool { return entryLess(entries[i], entries[j]) })
}

// uvarintLen returns the number of bytes needed by binary.PutUvarint.
func uvarintLen(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

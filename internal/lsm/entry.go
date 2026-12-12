package lsm

import "bytes"

type Kind uint8

const (
	KindPut    Kind = 1
	KindDelete Kind = 2
)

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

func entryLess(a, b Entry) bool {
	if cmp := bytes.Compare(a.Key, b.Key); cmp != 0 {
		return cmp < 0
	}
	return a.Seq > b.Seq
}

func sortEntries(entries []Entry) {
	// Entries are small enough for sort.Slice; no allocation is needed.
	quickSortEntries(entries, 0, len(entries)-1)
}

func quickSortEntries(entries []Entry, lo, hi int) {
	for lo < hi {
		if hi-lo < 16 {
			for i := lo + 1; i <= hi; i++ {
				item := entries[i]
				j := i - 1
				for j >= lo && entryLess(item, entries[j]) {
					entries[j+1] = entries[j]
					j--
				}
				entries[j+1] = item
			}
			return
		}
		mid := lo + (hi-lo)/2
		if entryLess(entries[mid], entries[lo]) {
			entries[mid], entries[lo] = entries[lo], entries[mid]
		}
		if entryLess(entries[hi], entries[lo]) {
			entries[hi], entries[lo] = entries[lo], entries[hi]
		}
		if entryLess(entries[hi], entries[mid]) {
			entries[hi], entries[mid] = entries[mid], entries[hi]
		}
		pivot := entries[mid]
		i, j := lo, hi
		for i <= j {
			for entryLess(entries[i], pivot) {
				i++
			}
			for entryLess(pivot, entries[j]) {
				j--
			}
			if i <= j {
				entries[i], entries[j] = entries[j], entries[i]
				i++
				j--
			}
		}
		if j-lo < hi-i {
			quickSortEntries(entries, lo, j)
			lo = i
		} else {
			quickSortEntries(entries, i, hi)
			hi = j
		}
	}
}

func prefixID(key []byte, n int) uint64 {
	if n > len(key) {
		n = len(key)
	}
	var out uint64
	for i := 0; i < n; i++ {
		out = (out << 8) | uint64(key[i])
	}
	return out
}

func samePrefix(a, b []byte, n int) bool {
	if len(a) < n || len(b) < n {
		return false
	}
	return bytes.Equal(a[:n], b[:n])
}

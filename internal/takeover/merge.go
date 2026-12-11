package takeover

import "sort"

// Record is one version in an immutable segment.
type Record struct {
	Key       string
	Value     []byte
	Seq       uint64
	Tombstone bool
}

// MergeSegments performs the read/compaction arbitration used by the worker:
// the highest sequence number wins for each key, tombstones suppress older
// values, and the resulting table is ordered by key.
func MergeSegments(segments ...[]Record) []Record {
	latest := make(map[string]Record)
	for _, segment := range segments {
		for _, rec := range segment {
			old, ok := latest[rec.Key]
			if !ok || rec.Seq > old.Seq {
				latest[rec.Key] = rec
			}
		}
	}
	out := make([]Record, 0, len(latest))
	for _, rec := range latest {
		if rec.Tombstone {
			continue
		}
		out = append(out, rec)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

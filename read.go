package stagedlsm

import (
	"context"
	"sort"
	"strings"
)

// ReadOptions fences a read at a verified sequence. MaxSeq=0 means the
// current readable frontier captured under the same lock as the data lookup.
// In-memory version chains retain the latest values seen since Open, allowing
// an explicit MaxSeq to read a consistent older point without crossing the
// readable frontier.
type ReadOptions struct {
	MaxSeq uint64
}

// Get returns a copy of the value at the requested verified sequence.
func (s *Store) Get(ctx context.Context, key string, opts ReadOptions) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.closed.Load() {
		return nil, ErrClosed
	}

	s.dataMu.RLock()
	defer s.dataMu.RUnlock()
	status := s.state.Load().status
	maxSeq := opts.MaxSeq
	if maxSeq == 0 {
		maxSeq = status.ReadableSeq
	}
	if maxSeq > status.ReadableSeq {
		return nil, notReadable(maxSeq, status)
	}
	value, ok := versionAt(s.data[key], maxSeq)
	if !ok || value.tombstone {
		return nil, ErrNotFound
	}
	return append([]byte(nil), value.value...), nil
}

// Scan visits keys with the given prefix in lexical order. The callback runs
// while the read lock is held; callers should keep it short.
func (s *Store) Scan(ctx context.Context, prefix string, opts ReadOptions,
	fn func(key string, value []byte) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed.Load() {
		return ErrClosed
	}

	s.dataMu.RLock()
	defer s.dataMu.RUnlock()
	status := s.state.Load().status
	maxSeq := opts.MaxSeq
	if maxSeq == 0 {
		maxSeq = status.ReadableSeq
	}
	if maxSeq > status.ReadableSeq {
		return notReadable(maxSeq, status)
	}

	keys := make([]string, 0)
	for key, versions := range s.data {
		value, ok := versionAt(versions, maxSeq)
		if !ok || value.tombstone || !strings.HasPrefix(key, prefix) {
			continue
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return err
		}
		value, _ := versionAt(s.data[key], maxSeq)
		if err := fn(key, append([]byte(nil), value.value...)); err != nil {
			return err
		}
	}
	return nil
}

func versionAt(versions []cell, maxSeq uint64) (cell, bool) {
	index := sort.Search(len(versions), func(i int) bool {
		return versions[i].seq > maxSeq
	})
	if index == 0 {
		return cell{}, false
	}
	return versions[index-1], true
}

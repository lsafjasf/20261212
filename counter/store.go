package counter

import (
	"fmt"
	"sync"
	"sync/atomic"
)

type shard struct {
	mu        sync.RWMutex
	values    map[string]int64
	seq       uint64
	capturing bool
	gen       uint64
	dirty     map[string]int64
	exact     map[string][]int64
	bytes     int64
}

type Store struct {
	shards     [ShardCount]shard
	dirtyBytes atomic.Int64
	reserved   atomic.Int64
	external   atomic.Int64
	limit      atomic.Int64
	bypass     atomic.Bool
	waitMu     sync.Mutex
	cond       *sync.Cond
}

func NewStore() *Store {
	s := &Store{}
	s.cond = sync.NewCond(&s.waitMu)
	for i := range s.shards {
		s.shards[i].values = make(map[string]int64)
	}
	return s
}

func (s *Store) SetMigrationLimit(bytes int64) {
	s.external.Store(0)
	s.limit.Store(bytes)
	s.bypass.Store(false)
}

func (s *Store) ReleaseBackpressure() {
	s.bypass.Store(true)
	s.signalBudget()
}

func (s *Store) signalBudget() {
	s.waitMu.Lock()
	s.cond.Broadcast()
	s.waitMu.Unlock()
}

func (s *Store) waitBudget(cost int64) {
	s.waitMu.Lock()
	defer s.waitMu.Unlock()
	for !s.bypass.Load() {
		limit := s.limit.Load()
		if limit <= 0 || s.dirtyBytes.Load()+s.external.Load()+s.reserved.Load()+cost <= limit {
			return
		}
		s.cond.Wait()
	}
}

func (s *Store) reserveUpdate(key string) (int64, bool) {
	cost := int64(len(key)) + 32
	for {
		limit := s.limit.Load()
		if limit <= 0 || s.bypass.Load() {
			return 0, true
		}
		current := s.reserved.Load()
		if s.dirtyBytes.Load()+s.external.Load()+current+cost > limit {
			return cost, false
		}
		if s.reserved.CompareAndSwap(current, current+cost) {
			if s.bypass.Load() {
				s.reserved.Add(-cost)
				return 0, true
			}
			return cost, true
		}
	}
}

func addInt64(a, b int64) (int64, bool) {
	sum := a + b
	if (b > 0 && sum < a) || (b < 0 && sum > a) {
		return 0, false
	}
	return sum, true
}

func (s *Store) Apply(update Update) (int64, error) {
	if update.Key == "" {
		return 0, fmt.Errorf("empty counter key")
	}
	sh := &s.shards[shardFor(update.Key)]
	for {
		cost, reserved := s.reserveUpdate(update.Key)
		if !reserved {
			s.waitBudget(cost)
			continue
		}
		sh.mu.Lock()
		old := sh.values[update.Key]
		next, ok := addInt64(old, update.Delta)
		if !ok {
			sh.mu.Unlock()
			s.reserved.Add(-cost)
			s.signalBudget()
			return 0, ErrOverflow
		}
		byteDelta := int64(0)
		if sh.capturing {
			if deltas, exact := sh.exact[update.Key]; exact {
				sh.exact[update.Key] = append(deltas, update.Delta)
				byteDelta = 8
			} else if pending, exists := sh.dirty[update.Key]; exists {
				if merged, fits := addInt64(pending, update.Delta); fits {
					sh.dirty[update.Key] = merged
				} else {
					sh.exact[update.Key] = []int64{pending, update.Delta}
					delete(sh.dirty, update.Key)
					byteDelta = 16
				}
			} else {
				sh.dirty[update.Key] = update.Delta
				byteDelta = int64(len(update.Key)) + 32
			}
			sh.bytes += byteDelta
			s.dirtyBytes.Add(byteDelta)
		}
		s.reserved.Add(-cost)
		sh.values[update.Key] = next
		sh.seq++
		sh.mu.Unlock()
		if byteDelta < cost {
			s.signalBudget()
		}
		return next, nil
	}
}

func (s *Store) Read(key string) (int64, bool) {
	sh := &s.shards[shardFor(key)]
	sh.mu.RLock()
	value, ok := sh.values[key]
	sh.mu.RUnlock()
	return value, ok
}

func (s *Store) Total() int64 {
	var total int64
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.RLock()
		for _, value := range sh.values {
			total += value
		}
		sh.mu.RUnlock()
	}
	return total
}

func (s *Store) SnapshotShard(index uint16) Snapshot {
	sh := &s.shards[index]
	sh.mu.Lock()

	values := make(map[string]int64, len(sh.values))
	for key, value := range sh.values {
		values[key] = value
	}
	snapshot := Snapshot{Shard: index, Seq: sh.seq, Values: values}
	s.dirtyBytes.Add(-sh.bytes)
	sh.capturing = true
	sh.gen = 0
	sh.dirty = make(map[string]int64)
	sh.exact = make(map[string][]int64)
	sh.bytes = 0
	sh.mu.Unlock()
	s.signalBudget()
	return snapshot
}

func (s *Store) RestoreSnapshot(snapshot Snapshot) error {
	if snapshot.Shard >= ShardCount {
		return fmt.Errorf("invalid shard %d", snapshot.Shard)
	}
	sh := &s.shards[snapshot.Shard]
	sh.mu.Lock()
	defer sh.mu.Unlock()

	s.dirtyBytes.Add(-sh.bytes)
	sh.values = make(map[string]int64, len(snapshot.Values))
	for key, value := range snapshot.Values {
		sh.values[key] = value
	}
	sh.seq = snapshot.Seq
	sh.gen = 0
	sh.capturing = false
	sh.dirty = nil
	sh.exact = nil
	sh.bytes = 0
	return nil
}

func (s *Store) AbortCapture() {
	s.bypass.Store(true)
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		s.dirtyBytes.Add(-sh.bytes)
		sh.capturing = false
		sh.dirty = nil
		sh.exact = nil
		sh.bytes = 0
		sh.mu.Unlock()
	}
	s.external.Store(0)
	s.limit.Store(0)
	s.bypass.Store(false)
	s.signalBudget()
}

func (s *Store) SwapDirty(index uint16) (Generation, bool) {
	sh := &s.shards[index]
	sh.mu.Lock()

	if len(sh.dirty) == 0 && len(sh.exact) == 0 {
		sh.mu.Unlock()
		return Generation{}, false
	}
	sh.gen++
	generation := Generation{
		ID:     sh.gen,
		Shard:  index,
		ToSeq:  sh.seq,
		Deltas: sh.dirty,
		Exact:  sh.exact,
	}
	sh.dirty = make(map[string]int64)
	sh.exact = make(map[string][]int64)
	s.dirtyBytes.Add(-sh.bytes)
	s.external.Add(sh.bytes)
	sh.bytes = 0
	sh.mu.Unlock()
	s.signalBudget()
	return generation, true
}

func (s *Store) AckExternal(bytes int64) {
	s.external.Add(-bytes)
	s.signalBudget()
}

func (s *Store) ApplyGeneration(generation Generation) error {
	if generation.Shard >= ShardCount {
		return fmt.Errorf("invalid shard %d", generation.Shard)
	}
	sh := &s.shards[generation.Shard]
	sh.mu.Lock()
	defer sh.mu.Unlock()

	if generation.ID <= sh.gen {
		return nil
	}
	if generation.ID != sh.gen+1 {
		return fmt.Errorf("%w: got %d after %d", ErrGenerationGap, generation.ID, sh.gen)
	}
	if generation.ToSeq < sh.seq {
		return fmt.Errorf("%w: target seq %d, generation end %d", ErrSequenceGap, sh.seq, generation.ToSeq)
	}

	nextValues := make(map[string]int64, len(generation.Deltas)+len(generation.Exact))
	stage := func(key string, delta int64) error {
		base, seen := nextValues[key]
		if !seen {
			base = sh.values[key]
		}
		next, ok := addInt64(base, delta)
		if !ok {
			return ErrOverflow
		}
		nextValues[key] = next
		return nil
	}
	for key, delta := range generation.Deltas {
		if err := stage(key, delta); err != nil {
			return err
		}
	}
	for key, deltas := range generation.Exact {
		if _, overlap := generation.Deltas[key]; overlap {
			return fmt.Errorf("key %q appears in delta and exact sets", key)
		}
		for _, delta := range deltas {
			if err := stage(key, delta); err != nil {
				return err
			}
		}
	}
	for key, value := range nextValues {
		sh.values[key] = value
	}
	sh.seq = generation.ToSeq
	sh.gen = generation.ID
	return nil
}

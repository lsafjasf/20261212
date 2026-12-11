package vector

import (
	"context"
	"fmt"
	"sort"
	"sync"
)

// ShardedIndex partitions points by stable ID hash. Searches scatter to every
// shard, deduplicate IDs, and merge through the same ordering as MemoryIndex.
type ShardedIndex struct {
	mu     sync.RWMutex
	dim    int
	shards []*MemoryIndex
}

type ShardStat struct {
	Shard int
	Count int
}

func NewShardedIndex(dim, shardCount int) *ShardedIndex {
	if dim <= 0 || shardCount <= 0 {
		panic("vector: dimension and shard count must be positive")
	}
	shards := make([]*MemoryIndex, shardCount)
	for i := range shards {
		shards[i] = NewMemoryIndex(dim)
	}
	return &ShardedIndex{dim: dim, shards: shards}
}

func (s *ShardedIndex) Dim() int        { return s.dim }
func (s *ShardedIndex) ShardCount() int { return len(s.shards) }

func (s *ShardedIndex) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	total := 0
	for _, shard := range s.shards {
		total += shard.Len()
	}
	return total
}

func (s *ShardedIndex) Digest() Digest {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var combined Digest
	for _, shard := range s.shards {
		digest := shard.Digest()
		for i := range combined.Hash {
			combined.Hash[i] ^= digest.Hash[i]
		}
		combined.Count += digest.Count
	}
	return combined
}

func (s *ShardedIndex) Stats() []ShardStat {
	s.mu.RLock()
	defer s.mu.RUnlock()
	stats := make([]ShardStat, len(s.shards))
	for i, shard := range s.shards {
		stats[i] = ShardStat{Shard: i, Count: shard.Len()}
	}
	return stats
}

func (s *ShardedIndex) UpsertBatch(ctx context.Context, points []Point) error {
	partitions := make([][]Point, len(s.shards))
	for _, point := range points {
		index := s.shardIndex(point.ID)
		partitions[index] = append(partitions[index], point)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	errs := make([]error, len(s.shards))
	var wait sync.WaitGroup
	for i, partition := range partitions {
		if len(partition) == 0 {
			continue
		}
		wait.Add(1)
		go func(i int, partition []Point) {
			defer wait.Done()
			errs[i] = s.shards[i].UpsertBatch(ctx, partition)
		}(i, partition)
	}
	wait.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *ShardedIndex) DeleteBatch(ctx context.Context, ids []string) error {
	partitions := make([][]string, len(s.shards))
	for _, id := range ids {
		index := s.shardIndex(id)
		partitions[index] = append(partitions[index], id)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	errs := make([]error, len(s.shards))
	var wait sync.WaitGroup
	for i, partition := range partitions {
		if len(partition) == 0 {
			continue
		}
		wait.Add(1)
		go func(i int, partition []string) {
			defer wait.Done()
			errs[i] = s.shards[i].DeleteBatch(ctx, partition)
		}(i, partition)
	}
	wait.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *ShardedIndex) shardIndex(id string) int {
	const (
		offset64 = uint64(14695981039346656037)
		prime64  = uint64(1099511628211)
	)
	hash := offset64
	for i := 0; i < len(id); i++ {
		hash ^= uint64(id[i])
		hash *= prime64
	}
	return int(hash % uint64(len(s.shards)))
}

func (s *ShardedIndex) Snapshot(ctx context.Context) ([]Point, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	points := make([]Point, 0)
	for _, shard := range s.shards {
		shardPoints, err := shard.Snapshot(ctx)
		if err != nil {
			return nil, err
		}
		points = append(points, shardPoints...)
	}
	sort.Slice(points, func(i, j int) bool { return points[i].ID < points[j].ID })
	return points, nil
}

func (s *ShardedIndex) Search(ctx context.Context, query []float32, k int) ([]Hit, error) {
	if len(query) != s.dim {
		return nil, fmt.Errorf("%w: query=%d want=%d", ErrDimension, len(query), s.dim)
	}
	if k <= 0 {
		return []Hit{}, nil
	}

	type searchResult struct {
		hits []Hit
		err  error
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	results := make([]searchResult, len(s.shards))
	var wait sync.WaitGroup
	wait.Add(len(s.shards))
	for i, shard := range s.shards {
		go func(i int, shard *MemoryIndex) {
			defer wait.Done()
			results[i].hits, results[i].err = shard.Search(ctx, query, k)
		}(i, shard)
	}
	wait.Wait()

	unique := make(map[string]Hit, len(s.shards)*k)
	for _, result := range results {
		if result.err != nil {
			return nil, result.err
		}
		for _, hit := range result.hits {
			current, exists := unique[hit.ID]
			if !exists || hitBetter(hit, current) {
				unique[hit.ID] = hit
			}
		}
	}
	merged := make([]Hit, 0, len(unique))
	for _, hit := range unique {
		merged = append(merged, hit)
	}
	sort.Slice(merged, func(i, j int) bool { return hitBetter(merged[i], merged[j]) })
	if len(merged) > k {
		merged = merged[:k]
	}
	return merged, nil
}

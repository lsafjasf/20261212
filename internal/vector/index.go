package vector

import (
	"container/heap"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
)

var (
	ErrInvalidPoint = errors.New("invalid point")
	ErrDimension    = errors.New("vector dimension mismatch")
)

// Point is an externally identified vector. Version is used to make snapshot
// copies and concurrent mutation replays idempotent.
type Point struct {
	ID      string
	Vector  []float32
	Version uint64
}

// Hit is one entry in a nearest-neighbour result.
type Hit struct {
	ID       string
	Distance float32
	Version  uint64
}

type Searcher interface {
	Search(ctx context.Context, query []float32, k int) ([]Hit, error)
	Len() int
}

// Digest is an order-independent content fingerprint. It includes the point
// count so an empty set cannot collide with a non-empty XOR cancellation.
type Digest struct {
	Hash  [sha256.Size]byte
	Count int
}

func (d Digest) Equal(other Digest) bool {
	return d.Count == other.Count && d.Hash == other.Hash
}

func (d Digest) String() string {
	return fmt.Sprintf("%x:%d", d.Hash, d.Count)
}

type digestState struct {
	hash  [sha256.Size]byte
	count int
}

func pointHash(point Point) [sha256.Size]byte {
	var header [8]byte
	h := sha256.New()
	binary.LittleEndian.PutUint64(header[:], point.Version)
	_, _ = h.Write(header[:])
	binary.LittleEndian.PutUint64(header[:], uint64(len(point.ID)))
	_, _ = h.Write(header[:])
	_, _ = h.Write([]byte(point.ID))
	binary.LittleEndian.PutUint64(header[:], uint64(len(point.Vector)))
	_, _ = h.Write(header[:])
	for _, value := range point.Vector {
		binary.LittleEndian.PutUint32(header[:4], math.Float32bits(value))
		_, _ = h.Write(header[:4])
	}
	var result [sha256.Size]byte
	copy(result[:], h.Sum(nil))
	return result
}

func (d *digestState) add(point Point) {
	hash := pointHash(point)
	for i := range d.hash {
		d.hash[i] ^= hash[i]
	}
	d.count++
}

func (d *digestState) remove(point Point) {
	hash := pointHash(point)
	for i := range d.hash {
		d.hash[i] ^= hash[i]
	}
	d.count--
}

func (d *digestState) snapshot() Digest {
	return Digest{Hash: d.hash, Count: d.count}
}

// MemoryIndex is an exact, deterministic in-memory vector index.
type MemoryIndex struct {
	mu     sync.RWMutex
	dim    int
	points map[string]Point
	digest digestState
}

func NewMemoryIndex(dim int) *MemoryIndex {
	if dim <= 0 {
		panic("vector: dimension must be positive")
	}
	return &MemoryIndex{dim: dim, points: make(map[string]Point)}
}

func (m *MemoryIndex) Dim() int { return m.dim }

func (m *MemoryIndex) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.points)
}

func (m *MemoryIndex) Digest() Digest {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.digest.snapshot()
}

func (m *MemoryIndex) UpsertBatch(ctx context.Context, points []Point) error {
	for i := range points {
		if err := ctx.Err(); err != nil {
			return err
		}
		if points[i].ID == "" || len(points[i].Vector) != m.dim {
			return fmt.Errorf("%w: id=%q dim=%d want=%d", ErrInvalidPoint, points[i].ID, len(points[i].Vector), m.dim)
		}
		for _, value := range points[i].Vector {
			if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
				return fmt.Errorf("%w: id=%q contains non-finite value", ErrInvalidPoint, points[i].ID)
			}
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	for _, source := range points {
		current, exists := m.points[source.ID]
		if exists && source.Version < current.Version {
			continue
		}
		if exists {
			m.digest.remove(current)
		}
		point := Point{ID: source.ID, Vector: append([]float32(nil), source.Vector...), Version: source.Version}
		m.points[point.ID] = point
		m.digest.add(point)
	}
	return nil
}

func (m *MemoryIndex) DeleteBatch(ctx context.Context, ids []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		if point, exists := m.points[id]; exists {
			delete(m.points, id)
			m.digest.remove(point)
		}
	}
	return nil
}

func (m *MemoryIndex) Snapshot(ctx context.Context) ([]Point, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make([]Point, 0, len(m.points))
	for _, point := range m.points {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		result = append(result, Point{
			ID:      point.ID,
			Vector:  append([]float32(nil), point.Vector...),
			Version: point.Version,
		})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result, nil
}

func (m *MemoryIndex) Search(ctx context.Context, query []float32, k int) ([]Hit, error) {
	if len(query) != m.dim {
		return nil, fmt.Errorf("%w: query=%d want=%d", ErrDimension, len(query), m.dim)
	}
	if k <= 0 {
		return []Hit{}, nil
	}
	for _, value := range query {
		if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
			return nil, fmt.Errorf("%w: query contains non-finite value", ErrDimension)
		}
	}

	m.mu.RLock()
	defer m.mu.RUnlock()
	best := &hitHeap{}
	heap.Init(best)
	for _, point := range m.points {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		hit := Hit{ID: point.ID, Distance: squaredL2(query, point.Vector), Version: point.Version}
		if best.Len() < k {
			heap.Push(best, hit)
			continue
		}
		if hitBetter(hit, (*best)[0]) {
			(*best)[0] = hit
			heap.Fix(best, 0)
		}
	}

	result := make([]Hit, best.Len())
	copy(result, *best)
	sort.Slice(result, func(i, j int) bool { return hitBetter(result[i], result[j]) })
	return result, nil
}

func squaredL2(left, right []float32) float32 {
	var sum float64
	for i := range left {
		delta := float64(left[i]) - float64(right[i])
		sum += delta * delta
	}
	return float32(sum)
}

func hitBetter(left, right Hit) bool {
	if left.Distance != right.Distance {
		return left.Distance < right.Distance
	}
	return left.ID < right.ID
}

type hitHeap []Hit

func (h hitHeap) Len() int { return len(h) }

func (h hitHeap) Less(i, j int) bool {
	if h[i].Distance != h[j].Distance {
		return h[i].Distance > h[j].Distance
	}
	return h[i].ID > h[j].ID
}

func (h hitHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *hitHeap) Push(value any) { *h = append(*h, value.(Hit)) }

func (h *hitHeap) Pop() any {
	old := *h
	last := old[len(old)-1]
	*h = old[:len(old)-1]
	return last
}

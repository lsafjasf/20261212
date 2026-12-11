package vector

import (
	"context"
	"fmt"
	"math/rand"
	"reflect"
	"testing"
)

func makePoints(count, dim int) []Point {
	rng := rand.New(rand.NewSource(42))
	points := make([]Point, count)
	for i := range points {
		values := make([]float32, dim)
		for j := range values {
			values[j] = rng.Float32()
		}
		points[i] = Point{ID: fmt.Sprintf("doc-%06d", i), Vector: values, Version: uint64(i + 1)}
	}
	return points
}

func TestShardedSearchMatchesSingleVolume(t *testing.T) {
	ctx := context.Background()
	dim := 6
	points := makePoints(5_000, dim)
	single := NewMemoryIndex(dim)
	sharded := NewShardedIndex(dim, 16)
	if err := single.UpsertBatch(ctx, points); err != nil {
		t.Fatal(err)
	}
	if err := sharded.UpsertBatch(ctx, points); err != nil {
		t.Fatal(err)
	}

	rng := rand.New(rand.NewSource(99))
	for queryIndex := 0; queryIndex < 100; queryIndex++ {
		query := make([]float32, dim)
		for i := range query {
			query[i] = rng.Float32()
		}
		want, err := single.Search(ctx, query, 20)
		if err != nil {
			t.Fatal(err)
		}
		got, err := sharded.Search(ctx, query, 20)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("query %d: sharded hits differ\n got=%v\nwant=%v", queryIndex, got, want)
		}
	}
	if !single.Digest().Equal(sharded.Digest()) {
		t.Fatalf("digest differs: single=%s sharded=%s", single.Digest(), sharded.Digest())
	}
}

func TestTieBreakIsStableAndDeduplicated(t *testing.T) {
	ctx := context.Background()
	points := []Point{
		{ID: "c", Vector: []float32{1, 1}, Version: 1},
		{ID: "a", Vector: []float32{1, 1}, Version: 1},
		{ID: "b", Vector: []float32{1, 1}, Version: 1},
	}
	sharded := NewShardedIndex(2, 3)
	if err := sharded.UpsertBatch(ctx, points); err != nil {
		t.Fatal(err)
	}
	hits, err := sharded.Search(ctx, []float32{1, 1}, 10)
	if err != nil {
		t.Fatal(err)
	}
	got := []string{hits[0].ID, hits[1].ID, hits[2].ID}
	want := []string{"a", "b", "c"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

func TestVersioningAndDelete(t *testing.T) {
	ctx := context.Background()
	index := NewMemoryIndex(2)
	if err := index.UpsertBatch(ctx, []Point{{ID: "x", Vector: []float32{1, 0}, Version: 2}}); err != nil {
		t.Fatal(err)
	}
	if err := index.UpsertBatch(ctx, []Point{{ID: "x", Vector: []float32{0, 1}, Version: 1}}); err != nil {
		t.Fatal(err)
	}
	hits, err := index.Search(ctx, []float32{1, 0}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].Distance != 0 {
		t.Fatalf("stale version replaced newer point: %+v", hits)
	}
	if err := index.DeleteBatch(ctx, []string{"x"}); err != nil {
		t.Fatal(err)
	}
	if index.Len() != 0 || index.Digest().Count != 0 {
		t.Fatalf("delete left state: len=%d digest=%s", index.Len(), index.Digest())
	}
}

func BenchmarkShardedSearch100k(b *testing.B) {
	ctx := context.Background()
	points := makePoints(100_000, 8)
	index := NewShardedIndex(8, 32)
	if err := index.UpsertBatch(ctx, points); err != nil {
		b.Fatal(err)
	}
	query := []float32{0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := index.Search(ctx, query, 10); err != nil {
			b.Fatal(err)
		}
	}
}

package migration

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"testing"
	"time"

	"vectoridx/internal/vector"
)

func testPoints(count, dim int) []vector.Point {
	rng := rand.New(rand.NewSource(7))
	points := make([]vector.Point, count)
	for i := range points {
		values := make([]float32, dim)
		for j := range values {
			values[j] = rng.Float32()
		}
		points[i] = vector.Point{
			ID:      fmt.Sprintf("vec-%07d", i),
			Vector:  values,
			Version: uint64(i + 1),
		}
	}
	return points
}

func waitForState(t *testing.T, migrator *Migrator, want State, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if migrator.State() == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("state did not become %s; current=%s", want, migrator.State())
}

func TestMigratePreservesNeighbourhoods(t *testing.T) {
	ctx := context.Background()
	const (
		dim   = 8
		count = 50_000
	)
	points := testPoints(count, dim)
	source := vector.NewMemoryIndex(dim)
	if err := source.UpsertBatch(ctx, points); err != nil {
		t.Fatal(err)
	}
	destination := vector.NewShardedIndex(dim, 32)
	migrator := NewMigrator(source, destination, Config{
		BatchSize:       2_048,
		ProbeCount:      128,
		ProbeK:          10,
		BackgroundShare: 0.5,
	})
	report, err := migrator.Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !report.DigestEqual || report.HitSetDiff != 0 || report.DuplicateResults != 0 {
		t.Fatalf("consistency failed: %+v", report)
	}
	if report.SourceVectors != count || report.DestinationVectors != count {
		t.Fatalf("unexpected counts: %+v", report)
	}
	if report.ProbeQueries == 0 {
		t.Fatal("no verification probes ran")
	}
	if !report.SwitchWithinBudget() {
		t.Fatalf("switch took %s, budget=%s", report.SwitchDuration, SwitchBudget)
	}
	if migrator.Router().Generation() != "sharded-volume" {
		t.Fatalf("router generation=%s", migrator.Router().Generation())
	}

	for i := 0; i < 200; i++ {
		query := points[i*len(points)/200].Vector
		before, err := source.Search(ctx, query, 10)
		if err != nil {
			t.Fatal(err)
		}
		after, err := migrator.Router().Search(ctx, query, 10)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(before, after) {
			t.Fatalf("query %d changed neighbourhood: before=%v after=%v", i, before, after)
		}
	}
}

func TestWritesDuringBackfillAreReplayed(t *testing.T) {
	ctx := context.Background()
	const (
		dim   = 4
		count = 8_000
	)
	points := testPoints(count, dim)
	source := vector.NewMemoryIndex(dim)
	if err := source.UpsertBatch(ctx, points); err != nil {
		t.Fatal(err)
	}
	destination := vector.NewShardedIndex(dim, 16)
	migrator := NewMigrator(source, destination, Config{
		BatchSize:          64,
		ProbeCount:         32,
		ProbeK:             5,
		LinkBytesPerSecond: 4_000_000,
		BackgroundShare:    0.5,
	})
	type result struct {
		report Report
		err    error
	}
	done := make(chan result, 1)
	go func() {
		report, err := migrator.Run(ctx)
		done <- result{report: report, err: err}
	}()

	waitForState(t, migrator, StateBackfill, time.Second)
	time.Sleep(5 * time.Millisecond)
	if err := migrator.Write(ctx, []vector.Point{{
		ID:      "live-point",
		Vector:  []float32{0, 0, 0, 0},
		Version: 1_000_000,
	}}, []string{points[0].ID}); err != nil {
		t.Fatal(err)
	}

	outcome := <-done
	if outcome.err != nil {
		t.Fatal(outcome.err)
	}
	if !outcome.report.DigestEqual || outcome.report.HitSetDiff != 0 {
		t.Fatalf("write not replayed: %+v", outcome.report)
	}
	if migrator.State() != StateComplete {
		t.Fatalf("state=%s", migrator.State())
	}
	snapshot, err := destination.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	foundLive, foundDeleted := false, false
	for _, point := range snapshot {
		foundLive = foundLive || point.ID == "live-point"
		foundDeleted = foundDeleted || point.ID == points[0].ID
	}
	if !foundLive || foundDeleted {
		t.Fatalf("destination did not apply concurrent mutation: live=%t deleted=%t", foundLive, foundDeleted)
	}
}

func TestConsistencyFailureKeepsOldGeneration(t *testing.T) {
	ctx := context.Background()
	points := testPoints(1_000, 4)
	source := vector.NewMemoryIndex(4)
	if err := source.UpsertBatch(ctx, points); err != nil {
		t.Fatal(err)
	}
	destination := vector.NewShardedIndex(4, 8)
	if err := destination.UpsertBatch(ctx, []vector.Point{{
		ID: "stale-extra", Vector: []float32{9, 9, 9, 9}, Version: 1,
	}}); err != nil {
		t.Fatal(err)
	}
	migrator := NewMigrator(source, destination, Config{ProbeCount: 10, ProbeK: 5})
	report, err := migrator.Run(ctx)
	if !errors.Is(err, ErrConsistency) {
		t.Fatalf("got err=%v report=%+v", err, report)
	}
	if migrator.Router().Generation() != "single-volume" {
		t.Fatalf("unsafe generation switch: %s", migrator.Router().Generation())
	}
	if report.DigestEqual {
		t.Fatal("digest unexpectedly equal")
	}
}

func TestBackgroundBandwidthIsHalfOfLink(t *testing.T) {
	config := Config{LinkBytesPerSecond: 100_000_000, BackgroundShare: 0.5}.withDefaults()
	if got := config.backgroundBytesPerSecond(); got != 50_000_000 {
		t.Fatalf("background bandwidth=%f want=%f", got, 50_000_000.0)
	}
}

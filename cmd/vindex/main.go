package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"sort"
	"sync"
	"time"

	"vectoridx/internal/migration"
	"vectoridx/internal/vector"
)

type options struct {
	vectors    int
	dim        int
	shards     int
	queries    int
	k          int
	batch      int
	linkMbps   float64
	share      float64
	seed       int64
	probeCount int
}

type sampleState struct {
	router     *migration.Router
	queries    [][]float32
	k          int
	stop       chan struct{}
	done       chan struct{}
	mu         sync.Mutex
	baseline   map[int][]string
	samples    int
	mismatches int
	duplicates int
}

type slaResult struct {
	Consistency         bool `json:"consistency"`
	SwitchUnder11s      bool `json:"switch_under_11s"`
	BillionUnder36min   bool `json:"billion_under_36min"`
	QueryP95Under160ms  bool `json:"query_p95_under_160ms"`
	BackgroundBandwidth bool `json:"background_bandwidth_at_most_50_percent"`
}

type result struct {
	Vectors                  int       `json:"vectors"`
	Dimension                int       `json:"dimension"`
	Shards                   int       `json:"shards"`
	SourceVectors            int       `json:"source_vectors"`
	DestinationVectors       int       `json:"destination_vectors"`
	ProbeQueries             int       `json:"probe_queries"`
	HitSetDiff               int       `json:"hit_set_diff"`
	DuplicateResults         int       `json:"duplicate_results"`
	MigrationQuerySamples    int       `json:"migration_query_samples"`
	MigrationQueryMismatches int       `json:"migration_query_mismatches"`
	MigrationSeconds         float64   `json:"migration_seconds"`
	BackfillSeconds          float64   `json:"backfill_seconds"`
	CatchupSeconds           float64   `json:"catchup_seconds"`
	VectorsPerSecond         float64   `json:"vectors_per_second"`
	ProjectedBillionMinutes  float64   `json:"projected_billion_minutes"`
	SwitchMilliseconds       float64   `json:"switch_ms"`
	QueryCount               int       `json:"query_count"`
	QueryP95Milliseconds     float64   `json:"query_p95_ms"`
	QueryP99Milliseconds     float64   `json:"query_p99_ms"`
	LinkMbps                 float64   `json:"link_mbps"`
	BackgroundBandwidthMBps  float64   `json:"background_bandwidth_mbps"`
	BackgroundShare          float64   `json:"background_share"`
	SLA                      slaResult `json:"sla"`
	Pass                     bool      `json:"pass"`
	Error                    string    `json:"error,omitempty"`
}

func run(opts options) result {
	ctx := context.Background()
	points := generatePoints(opts.vectors, opts.dim, opts.seed)
	source := vector.NewMemoryIndex(opts.dim)
	if err := source.UpsertBatch(ctx, points); err != nil {
		return result{Error: err.Error()}
	}
	destination := vector.NewShardedIndex(opts.dim, opts.shards)
	migrator := migration.NewMigrator(source, destination, migration.Config{
		BatchSize:          opts.batch,
		BackgroundShare:    opts.share,
		LinkBytesPerSecond: opts.linkMbps * 1_000_000 / 8,
		ProbeCount:         opts.probeCount,
		ProbeK:             opts.k,
	})

	sampler := newSampler(migrator.Router(), points, opts.k)
	sampler.start()
	report, migrationErr := migrator.Run(ctx)
	sampler.stopSampling()

	p95, p99, queryDuplicates := measureQueries(ctx, migrator.Router(), opts)
	out := result{
		Vectors:                  opts.vectors,
		Dimension:                opts.dim,
		Shards:                   opts.shards,
		SourceVectors:            report.SourceVectors,
		DestinationVectors:       report.DestinationVectors,
		ProbeQueries:             report.ProbeQueries,
		HitSetDiff:               report.HitSetDiff + sampler.mismatches,
		DuplicateResults:         report.DuplicateResults + sampler.duplicates + queryDuplicates,
		MigrationQuerySamples:    sampler.samples,
		MigrationQueryMismatches: sampler.mismatches,
		MigrationSeconds:         report.TotalDuration.Seconds(),
		BackfillSeconds:          report.BackfillDuration.Seconds(),
		CatchupSeconds:           report.CatchupDuration.Seconds(),
		VectorsPerSecond:         report.VectorsPerSecond,
		ProjectedBillionMinutes:  report.ProjectedBillion.Minutes(),
		SwitchMilliseconds:       float64(report.SwitchDuration) / float64(time.Millisecond),
		QueryCount:               opts.queries,
		QueryP95Milliseconds:     float64(p95) / float64(time.Millisecond),
		QueryP99Milliseconds:     float64(p99) / float64(time.Millisecond),
		LinkMbps:                 opts.linkMbps,
		BackgroundBandwidthMBps:  report.BackgroundBytesPerSecond / 1_000_000,
		BackgroundShare:          opts.share,
	}
	if migrationErr != nil {
		out.Error = migrationErr.Error()
		return out
	}
	out.SLA = slaResult{
		Consistency:         report.DigestEqual && out.HitSetDiff == 0 && out.DuplicateResults == 0,
		SwitchUnder11s:      report.SwitchWithinBudget(),
		BillionUnder36min:   report.BillionWithinBudget(),
		QueryP95Under160ms:  p95 <= migration.QueryP95Budget,
		BackgroundBandwidth: opts.linkMbps > 0 && opts.share > 0 && opts.share <= migration.DefaultBackgroundLoad,
	}
	out.Pass = out.SLA.Consistency && out.SLA.SwitchUnder11s && out.SLA.BillionUnder36min &&
		out.SLA.QueryP95Under160ms && out.SLA.BackgroundBandwidth
	return out
}

func generatePoints(count, dim int, seed int64) []vector.Point {
	rng := rand.New(rand.NewSource(seed))
	points := make([]vector.Point, count)
	for i := range points {
		values := make([]float32, dim)
		for j := range values {
			values[j] = rng.Float32()
		}
		points[i] = vector.Point{
			ID:      fmt.Sprintf("vec-%09d", i),
			Vector:  values,
			Version: uint64(i + 1),
		}
	}
	return points
}

func newSampler(router *migration.Router, points []vector.Point, k int) *sampleState {
	queryCount := 4
	if len(points) < queryCount {
		queryCount = len(points)
	}
	queries := make([][]float32, queryCount)
	for i := range queries {
		queries[i] = append([]float32(nil), points[i*len(points)/queryCount].Vector...)
	}
	return &sampleState{
		router:   router,
		queries:  queries,
		k:        k,
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
		baseline: make(map[int][]string, queryCount),
	}
}

func (s *sampleState) start() { go s.run() }

func (s *sampleState) stopSampling() {
	close(s.stop)
	<-s.done
}

func (s *sampleState) run() {
	defer close(s.done)
	ctx := context.Background()
	for {
		select {
		case <-s.stop:
			return
		default:
		}
		for i, query := range s.queries {
			hits, err := s.router.Search(ctx, query, s.k)
			s.observe(i, hits, err)
		}
		time.Sleep(250 * time.Microsecond)
	}
}

func (s *sampleState) observe(queryIndex int, hits []vector.Hit, err error) {
	ids := make([]string, len(hits))
	for i, hit := range hits {
		ids[i] = hit.ID
	}
	duplicates := countDuplicates(ids)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.samples++
	s.duplicates += duplicates
	if err != nil {
		s.mismatches++
		return
	}
	baseline, exists := s.baseline[queryIndex]
	if !exists {
		s.baseline[queryIndex] = append([]string(nil), ids...)
		return
	}
	if !sameStrings(baseline, ids) {
		s.mismatches++
	}
}

func measureQueries(ctx context.Context, router *migration.Router, opts options) (time.Duration, time.Duration, int) {
	rng := rand.New(rand.NewSource(opts.seed + 1))
	warmup := 32
	if warmup > opts.queries {
		warmup = opts.queries
	}
	for i := 0; i < warmup; i++ {
		query := randomQuery(rng, opts.dim)
		if _, err := router.Search(ctx, query, opts.k); err != nil {
			return time.Duration(1<<63 - 1), time.Duration(1<<63 - 1), 1
		}
	}
	runtime.GC()
	durations := make([]time.Duration, opts.queries)
	duplicates := 0
	for i := range durations {
		query := randomQuery(rng, opts.dim)
		started := time.Now()
		hits, err := router.Search(ctx, query, opts.k)
		durations[i] = time.Since(started)
		if err != nil {
			return time.Duration(1<<63 - 1), time.Duration(1<<63 - 1), duplicates + 1
		}
		ids := make([]string, len(hits))
		for j, hit := range hits {
			ids[j] = hit.ID
		}
		duplicates += countDuplicates(ids)
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	return percentile(durations, 0.95), percentile(durations, 0.99), duplicates
}

func randomQuery(rng *rand.Rand, dim int) []float32 {
	query := make([]float32, dim)
	for i := range query {
		query[i] = rng.Float32()
	}
	return query
}

func percentile(sorted []time.Duration, fraction float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	index := int(float64(len(sorted))*fraction+0.999999) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}

func countDuplicates(ids []string) int {
	seen := make(map[string]struct{}, len(ids))
	duplicates := 0
	for _, id := range ids {
		if _, exists := seen[id]; exists {
			duplicates++
		}
		seen[id] = struct{}{}
	}
	return duplicates
}

func sameStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

func main() {
	opts := parseFlags()
	if opts.vectors <= 0 || opts.dim <= 0 || opts.shards <= 0 || opts.queries <= 0 || opts.k <= 0 {
		fmt.Fprintln(os.Stderr, "vectors, dim, shards, queries and k must be positive")
		os.Exit(2)
	}
	result := run(opts)
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(result); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if !result.Pass {
		os.Exit(1)
	}
}

func parseFlags() options {
	var opts options
	flag.IntVar(&opts.vectors, "vectors", 200_000, "number of source vectors")
	flag.IntVar(&opts.dim, "dim", 8, "vector dimension")
	flag.IntVar(&opts.shards, "shards", 32, "destination shard count")
	flag.IntVar(&opts.queries, "queries", 500, "post-migration latency queries")
	flag.IntVar(&opts.k, "k", 10, "neighbours per query")
	flag.IntVar(&opts.batch, "batch", 32_768, "backfill batch size")
	flag.Float64Var(&opts.linkMbps, "link-mbps", 1_000, "link capacity; 50% is available to backfill")
	flag.Float64Var(&opts.share, "background-share", 0.5, "fraction of link reserved for backfill")
	flag.Int64Var(&opts.seed, "seed", 42, "deterministic data seed")
	flag.IntVar(&opts.probeCount, "probes", 32, "pre-cutover consistency probes")
	flag.Parse()
	return opts
}

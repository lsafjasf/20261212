package bench

import (
	"context"
	"os"
	"path/filepath"
	"time"

	"layerhandover/internal/catalog"
	"layerhandover/internal/migrate"
	"layerhandover/internal/repo"
)

type Config struct {
	Layers      int
	LayerSize   int
	Workers     int
	PullWorkers int
	Baseline    time.Duration
	PostWindow  time.Duration
	Root        string
	Keep        bool
}

type PullWindow struct {
	DurationMS       float64 `json:"duration_ms"`
	Bytes            int64   `json:"bytes"`
	Requests         int64   `json:"requests"`
	Errors           int64   `json:"errors"`
	DigestMismatches int64   `json:"digest_mismatches"`
	MixedGenerations int64   `json:"mixed_generations"`
	GenerationOne    int64   `json:"generation_one_requests"`
	GenerationTwo    int64   `json:"generation_two_requests"`
	ThroughputMiBps  float64 `json:"throughput_mib_per_second"`
}

type Checks struct {
	ManifestComplete     bool `json:"manifest_complete"`
	DigestsVerified      bool `json:"digests_verified"`
	ZeroMixedGenerations bool `json:"zero_mixed_generations"`
	ZeroDigestMismatches bool `json:"zero_digest_mismatches"`
	ZeroPullErrors       bool `json:"zero_pull_errors"`
	CutoverWithin18s     bool `json:"cutover_within_18s"`
	MigrationWithin12m   bool `json:"migration_within_12m"`
	TempWithin12Percent  bool `json:"temp_within_12_percent"`
	ThroughputAtLeast75  bool `json:"pull_throughput_at_least_75_percent"`
	ActiveGenerationTwo  bool `json:"active_generation_two"`
}

type Result struct {
	Config           Config         `json:"config"`
	WorkDirectory    string         `json:"work_directory,omitempty"`
	SourceRepository string         `json:"source_repository"`
	TargetRepository string         `json:"target_repository"`
	BaselinePull     PullWindow     `json:"baseline_pull"`
	DuringMigration  PullWindow     `json:"during_migration_pull"`
	AfterMigration   PullWindow     `json:"after_migration_pull"`
	ThroughputRatio  float64        `json:"pull_throughput_ratio"`
	Migration        migrate.Report `json:"migration"`
	Elapsed          time.Duration  `json:"-"`
	ElapsedMS        float64        `json:"elapsed_ms"`
	Checks           Checks         `json:"checks"`
	Pass             bool           `json:"pass"`
}

func Run(ctx context.Context, config Config) (result Result, err error) {
	if err := validateConfig(&config); err != nil {
		return result, err
	}
	result.Config = config
	root, err := os.MkdirTemp(config.Root, "layerhandover-")
	if err != nil {
		return result, err
	}
	if config.Keep {
		result.WorkDirectory = root
	} else {
		defer os.RemoveAll(root)
	}
	sourcePath := filepath.Join(root, "source")
	targetPath := filepath.Join(root, "target")
	source, err := repo.NewFSStore("source", sourcePath, nil)
	if err != nil {
		return result, err
	}
	activeBytes := int64(config.Layers) * int64(config.LayerSize)
	tempLimit := activeBytes * 12 / 100
	limiter := repo.NewSpaceLimiter(tempLimit)
	target, err := repo.NewFSStore("target", targetPath, limiter)
	if err != nil {
		return result, err
	}
	result.SourceRepository = source.ID()
	result.TargetRepository = target.ID()

	start := time.Now()
	manifest, err := seedLayers(ctx, source, config.Layers, config.LayerSize, config.Workers)
	if err != nil {
		return result, err
	}
	generation, err := catalog.NewGeneration(1, source, manifest)
	if err != nil {
		return result, err
	}
	active, err := catalog.New(generation)
	if err != nil {
		return result, err
	}

	counters, stopPulls := startPullWorkers(ctx, active, config.PullWorkers)
	defer stopPulls()
	time.Sleep(250 * time.Millisecond)

	baselineStart := counters.snapshot()
	baselineStartTime := time.Now()
	if err := sleepContext(ctx, config.Baseline); err != nil {
		return result, err
	}
	baselineEnd := counters.snapshot()
	baselineDuration := time.Since(baselineStartTime)
	result.BaselinePull = window(baselineStart, baselineEnd, baselineDuration)

	beforeMigration := counters.snapshot()
	migrationStart := time.Now()
	report, err := migrate.Run(ctx, active, migrate.Options{
		SourceManifest: manifest,
		Source:         source,
		Target:         target,
		TargetSequence: 2,
		Workers:        config.Workers,
		TempLimiter:    limiter,
	})
	migrationDuration := time.Since(migrationStart)
	if err != nil {
		return result, err
	}
	result.Migration = report
	afterMigration := counters.snapshot()
	result.DuringMigration = window(beforeMigration, afterMigration, migrationDuration)

	if err := sleepContext(ctx, config.PostWindow); err != nil {
		return result, err
	}
	afterStart := afterMigration
	final := counters.snapshot()
	stopPulls()
	result.AfterMigration = window(afterStart, final, config.PostWindow)

	baselineRate := rate(result.BaselinePull)
	migrationRate := rate(result.DuringMigration)
	if baselineRate > 0 {
		result.ThroughputRatio = migrationRate / baselineRate
	}
	result.Checks = Checks{
		ManifestComplete: report.Checks.ManifestComplete,
		DigestsVerified:  report.Checks.DigestsVerified,
		ZeroMixedGenerations: result.DuringMigration.MixedGenerations == 0 &&
			result.BaselinePull.MixedGenerations == 0 &&
			result.AfterMigration.MixedGenerations == 0,
		ZeroDigestMismatches: result.DuringMigration.DigestMismatches == 0 &&
			result.BaselinePull.DigestMismatches == 0 &&
			result.AfterMigration.DigestMismatches == 0,
		ZeroPullErrors: result.DuringMigration.Errors == 0 &&
			result.BaselinePull.Errors == 0 &&
			result.AfterMigration.Errors == 0,
		CutoverWithin18s:    report.Checks.CutoverWithinBudget,
		MigrationWithin12m:  report.Checks.MigrationWithin12m,
		TempWithin12Percent: report.Checks.TempWithinBudget,
		ThroughputAtLeast75: baselineRate > 0 && result.ThroughputRatio >= 0.75,
		ActiveGenerationTwo: active.ActiveGeneration() == 2,
	}
	result.Pass = allChecksPass(result.Checks)
	result.Elapsed = time.Since(start)
	result.ElapsedMS = float64(result.Elapsed) / float64(time.Millisecond)
	return result, nil
}

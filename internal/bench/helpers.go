package bench

import (
	"context"
	"fmt"
	"runtime"
	"time"
)

func validateConfig(config *Config) error {
	if config.Layers < 1 {
		return fmt.Errorf("layers must be positive")
	}
	if config.LayerSize < 8 {
		return fmt.Errorf("layer size must be at least 8 bytes")
	}
	if config.Workers <= 0 {
		config.Workers = min(runtime.NumCPU()*4, 64)
	}
	if config.PullWorkers <= 0 {
		config.PullWorkers = min(runtime.NumCPU(), 8)
	}
	if config.Baseline <= 0 {
		config.Baseline = 2 * time.Second
	}
	if config.PostWindow < 0 {
		config.PostWindow = 0
	}
	return nil
}

func sleepContext(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func allChecksPass(checks Checks) bool {
	return checks.ManifestComplete &&
		checks.DigestsVerified &&
		checks.ZeroMixedGenerations &&
		checks.ZeroDigestMismatches &&
		checks.ZeroPullErrors &&
		checks.CutoverWithin18s &&
		checks.MigrationWithin12m &&
		checks.TempWithin12Percent &&
		checks.ThroughputAtLeast75 &&
		checks.ActiveGenerationTwo
}

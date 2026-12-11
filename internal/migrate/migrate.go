package migrate

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"time"

	"layerhandover/internal/catalog"
	"layerhandover/internal/repo"
)

var (
	ErrSourceNotActive = errors.New("source manifest is not the active generation")
	ErrInvalidTarget   = errors.New("invalid migration target")
)

type tempProvider interface {
	TempLimiter() *repo.SpaceLimiter
}

func Run(ctx context.Context, active *catalog.Catalog, opts Options) (Report, error) {
	start := time.Now()
	if opts.Source == nil || opts.Target == nil {
		return Report{}, fmt.Errorf("%w: source and target are required", ErrInvalidTarget)
	}
	if err := opts.SourceManifest.Validate(); err != nil {
		return Report{}, err
	}
	if opts.SourceManifest.Repository != opts.Source.ID() {
		return Report{}, fmt.Errorf("%w: source manifest belongs to %q, store is %q",
			ErrInvalidTarget, opts.SourceManifest.Repository, opts.Source.ID())
	}
	sourceDigest, err := opts.SourceManifest.Digest()
	if err != nil {
		return Report{}, err
	}
	if active != nil && active.ActiveManifestDigest() != sourceDigest {
		return Report{}, fmt.Errorf("%w: active digest %s, source digest %s",
			ErrSourceNotActive, active.ActiveManifestDigest(), sourceDigest)
	}
	if opts.TargetSequence <= opts.SourceManifest.Generation {
		return Report{}, fmt.Errorf("%w: target generation must increase", ErrInvalidTarget)
	}
	for _, layer := range opts.SourceManifest.UniqueLayers() {
		if _, err := opts.Source.Stat(ctx, layer.Digest); err != nil {
			return Report{}, fmt.Errorf("source layer %s: %w", layer.Digest, err)
		}
	}

	workers := opts.Workers
	if workers <= 0 {
		workers = min(runtime.NumCPU()*4, 64)
	}
	activeBytes := opts.SourceManifest.ActiveBytes()
	allowedTemp := activeBytes * 12 / 100
	limiter := opts.TempLimiter
	if limiter == nil {
		if provider, ok := opts.Target.(tempProvider); ok {
			limiter = provider.TempLimiter()
			if limiter == nil {
				return Report{}, fmt.Errorf("%w: filesystem target requires a temp limiter", ErrInvalidTarget)
			}
		}
	}
	if limiter != nil && limiter.Limit() > allowedTemp {
		return Report{}, fmt.Errorf("%w: temp limit %d exceeds 12%% budget %d",
			ErrInvalidTarget, limiter.Limit(), allowedTemp)
	}

	layers := opts.SourceManifest.UniqueLayers()
	sort.Slice(layers, func(i, j int) bool {
		if layers[i].Size == layers[j].Size {
			return layers[i].Digest < layers[j].Digest
		}
		return layers[i].Size > layers[j].Size
	})
	report := Report{
		SourceGeneration: opts.SourceManifest.Generation,
		TargetGeneration: opts.TargetSequence,
		SourceRepository: opts.Source.ID(),
		TargetRepository: opts.Target.ID(),
		SourceManifest:   sourceDigest,
		SourceLayers:     len(opts.SourceManifest.Layers),
		UniqueLayers:     len(layers),
		ActiveBytes:      activeBytes,
		TempLimitBytes:   allowedTemp,
	}
	report.Deduplicated = report.SourceLayers - report.UniqueLayers

	copyStart := time.Now()
	if err := copyLayers(ctx, opts.Source, opts.Target, layers, workers); err != nil {
		return report, fmt.Errorf("copy layers: %w", err)
	}
	report.CopyDuration = time.Since(copyStart)
	report.CopiedBytes = activeBytes

	verifyStart := time.Now()
	if err := verifyLayers(ctx, opts.Target, layers, workers); err != nil {
		return report, fmt.Errorf("verify target layers: %w", err)
	}
	report.VerifyDuration = time.Since(verifyStart)

	targetManifest := opts.SourceManifest
	targetManifest.Generation = opts.TargetSequence
	targetManifest.Repository = opts.Target.ID()
	generation, err := catalog.NewGeneration(opts.TargetSequence, opts.Target, targetManifest)
	if err != nil {
		return report, err
	}
	report.TargetManifest = generation.ManifestDigest()

	if active != nil {
		prepareStart := time.Now()
		prepared, err := active.Prepare(ctx, generation)
		report.PrepareDuration = time.Since(prepareStart)
		if err != nil {
			return report, fmt.Errorf("prepare cutover: %w", err)
		}
		report.CutoverDuration, err = prepared.Activate()
		if err != nil {
			return report, fmt.Errorf("activate cutover: %w", err)
		}
	}
	if limiter != nil {
		report.TempPeakBytes = limiter.Peak()
	}
	report.TotalDuration = time.Since(start)
	report.LayersPerSecond = float64(report.UniqueLayers) / report.TotalDuration.Seconds()
	report.finalize()
	return report, nil
}

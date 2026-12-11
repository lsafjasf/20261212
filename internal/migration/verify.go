package migration

import (
	"context"

	"vectoridx/internal/vector"
)

func (m *Migrator) verify(ctx context.Context) (setDiff, duplicates, probes int, err error) {
	points, err := m.source.Snapshot(ctx)
	if err != nil {
		return 0, 0, 0, err
	}
	probeCount := m.config.ProbeCount
	if probeCount > len(points) {
		probeCount = len(points)
	}
	for i := 0; i < probeCount; i++ {
		point := points[i*len(points)/probeCount]
		before, err := m.source.Search(ctx, point.Vector, m.config.ProbeK)
		if err != nil {
			return setDiff, duplicates, probes, err
		}
		after, err := m.destination.Search(ctx, point.Vector, m.config.ProbeK)
		if err != nil {
			return setDiff, duplicates, probes, err
		}
		diff, dup := compareHits(before, after)
		setDiff += diff
		duplicates += dup
		probes++
	}
	return setDiff, duplicates, probes, nil
}

func compareHits(left, right []vector.Hit) (setDiff, duplicates int) {
	leftSet := make(map[string]struct{}, len(left))
	rightSet := make(map[string]struct{}, len(right))
	for _, hit := range left {
		if _, exists := leftSet[hit.ID]; exists {
			duplicates++
		}
		leftSet[hit.ID] = struct{}{}
	}
	for _, hit := range right {
		if _, exists := rightSet[hit.ID]; exists {
			duplicates++
		}
		rightSet[hit.ID] = struct{}{}
	}
	for id := range leftSet {
		if _, exists := rightSet[id]; !exists {
			setDiff++
		}
	}
	for id := range rightSet {
		if _, exists := leftSet[id]; !exists {
			setDiff++
		}
	}
	return setDiff, duplicates
}

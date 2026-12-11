package bench

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"snapshotreclaim/internal/snapstore"
)

func runRestartProbe(opts Options, cfg snapstore.Config, stable map[string]string) (Check, Check, error) {
	var restartErrors []string
	probePayload := makePayload("expired-snapshot-probe", opts.BlockBytes, opts.Seed+9001)
	probeHash := contentHash(probePayload)
	probeID := "expired-snapshot-probe"
	store, err := snapstore.Open(cfg)
	if err != nil {
		return failedExpiredCheck(probeID, err), failedRestartCheck(err), err
	}
	if _, err := store.CreateSnapshotWithOverlay(probeID, 25*time.Millisecond, map[string][]byte{
		"probe": probePayload,
	}); err != nil {
		_ = store.Close()
		return failedExpiredCheck(probeID, err), failedRestartCheck(err), err
	}
	time.Sleep(50 * time.Millisecond)
	if err := store.Close(); err != nil {
		return failedExpiredCheck(probeID, err), failedRestartCheck(err), err
	}

	store, err = snapstore.Open(cfg)
	if err != nil {
		return failedExpiredCheck(probeID, err), failedRestartCheck(err), err
	}
	resurrected := false
	if handle, acquireErr := store.Acquire(probeID); acquireErr == nil {
		resurrected = true
		_ = handle.Close()
	} else if !errors.Is(acquireErr, snapstore.ErrSnapshotRetired) && !errors.Is(acquireErr, snapstore.ErrSnapshotExpired) {
		restartErrors = append(restartErrors, fmt.Sprintf("acquire expired probe: %v", acquireErr))
	}
	reclaimStats, reclaimErr := store.ReclaimAll(context.Background(), snapstore.ReclaimOptions{
		PlanID: "expired-probe", IncludeOrphans: true,
	})
	if reclaimErr != nil {
		restartErrors = append(restartErrors, fmt.Sprintf("reclaim expired probe: %v", reclaimErr))
	}
	_, statErr := os.Stat(filepath.Join(opts.WorkDir, "blocks", probeHash+".blk"))
	probeRemoved := os.IsNotExist(statErr)
	if statErr != nil && !os.IsNotExist(statErr) {
		restartErrors = append(restartErrors, fmt.Sprintf("probe stat: %v", statErr))
	}
	restartErrors = append(restartErrors, verifyActive(store, stable)...)
	remaining := len(store.RetiredSnapshotIDs())
	if err := store.Close(); err != nil {
		restartErrors = append(restartErrors, fmt.Sprintf("close after restart: %v", err))
	}

	expiredCheck := Check{
		Passed: !resurrected && probeRemoved && len(restartErrors) == 0,
		Detail: map[string]any{
			"restart_errors":      firstStrings(restartErrors, 5),
			"probe_block_removed": probeRemoved,
			"probe_deleted":       reclaimStats.DeletedCount,
			"probe_skipped":       reclaimStats.SkippedCount,
			"probe_resurrected":   resurrected,
		},
	}
	restartCheck := Check{
		Passed: len(restartErrors) == 0 && remaining == 0,
		Detail: map[string]any{
			"restart_errors":       firstStrings(restartErrors, 5),
			"remaining_candidates": remaining,
		},
	}
	return expiredCheck, restartCheck, nil
}

func failedExpiredCheck(probeID string, err error) Check {
	return Check{Passed: false, Detail: map[string]any{
		"restart_errors":      []string{fmt.Sprintf("%s: %v", probeID, err)},
		"probe_block_removed": false,
		"probe_deleted":       0,
		"probe_skipped":       0,
	}}
}

func failedRestartCheck(err error) Check {
	return Check{Passed: false, Detail: map[string]any{
		"restart_errors":       []string{err.Error()},
		"remaining_candidates": -1,
	}}
}

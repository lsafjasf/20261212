package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"tailreplica"
)

func executeTailPhase(ctx context.Context, cfg acceptanceConfig) (tailReport, error) {
	var report tailReport
	tailDir := filepath.Join(cfg.WorkDir, "tail")
	primaryDir := filepath.Join(tailDir, "primary")
	replicaDir := filepath.Join(tailDir, "replica")
	if err := os.MkdirAll(primaryDir, 0o755); err != nil {
		return report, err
	}
	if err := os.MkdirAll(replicaDir, 0o755); err != nil {
		return report, err
	}
	writerSummaryPath := filepath.Join(tailDir, "writer-summary.json")
	followerSummaryPath := filepath.Join(tailDir, "follower-summary.json")
	walPath := filepath.Join(primaryDir, "wal.log")

	follower, followerErr, err := startChild(ctx,
		"follow",
		"--file", walPath,
		"--interval", cfg.ScanInterval.String(),
		"--idle-timeout", cfg.TailLimit.String(),
		"--stop-txns", fmt.Sprint(cfg.TailTransactions),
		"--summary", followerSummaryPath,
	)
	if err != nil {
		return report, err
	}
	writer, writerErr, err := startChild(ctx,
		"write",
		"--dir", primaryDir,
		"--txns", fmt.Sprint(cfg.TailTransactions),
		"--records", fmt.Sprint(cfg.TailRecords),
		"--payload-bytes", fmt.Sprint(cfg.TailPayloadBytes),
		"--interval", cfg.TailWriteInterval.String(),
		"--summary", writerSummaryPath,
	)
	if err != nil {
		follower.Process.Kill()
		return report, err
	}

	snapshotsDone := make(chan struct{})
	var snapshotWG sync.WaitGroup
	snapshotWG.Add(1)
	go func() {
		defer snapshotWG.Done()
		ticker := time.NewTicker(25 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-snapshotsDone:
				return
			case <-ticker.C:
				prefix, scanErr := tailreplica.ReadPrefix(walPath)
				report.PrefixSnapshots++
				if scanErr != nil {
					report.SnapshotErrors++
					continue
				}
				for i := range prefix.Transactions {
					txn := prefix.Transactions[i]
					if txn.Records != cfg.TailRecords || txn.Frames != cfg.TailRecords+2 ||
						txn.CommitLSN <= txn.BeginLSN || txn.EndOffset <= txn.StartOffset {
						report.HalfTransactionsVisible++
					}
				}
			}
		}
	}()

	writerWaitErr := writer.Wait()
	close(snapshotsDone)
	snapshotWG.Wait()
	if writerWaitErr != nil {
		follower.Process.Kill()
		return report, fmt.Errorf("tail writer: %w: %s", writerWaitErr, writerErr.String())
	}
	followerWaitErr := follower.Wait()
	if followerWaitErr != nil {
		return report, fmt.Errorf("tail follower: %w: %s", followerWaitErr, followerErr.String())
	}

	var writerSummary tailreplica.WriteSummary
	if err := readJSON(writerSummaryPath, &writerSummary); err != nil {
		return report, err
	}
	var followerSummary followSummary
	if err := readJSON(followerSummaryPath, &followerSummary); err != nil {
		return report, err
	}
	report.WriterTransactions = writerSummary.Transactions
	report.ObservedTransactions = followerSummary.Transactions
	report.ExpectedLSNs = writerSummary.Transactions * (cfg.TailRecords + 2)
	report.ObservedLSNs = followerSummary.Frames
	report.DuplicateLSNs = followerSummary.DuplicateLSN
	report.OutOfOrderLSNs = followerSummary.LSNContinuityError
	report.MissingLSNs = report.ExpectedLSNs - report.ObservedLSNs
	if report.MissingLSNs < 0 {
		report.MissingLSNs = 0
	}
	report.LagSamples = followerSummary.Transactions
	report.LagP50MS = followerSummary.LagP50MS
	report.LagP95MS = followerSummary.LagP95MS
	report.LagP99MS = followerSummary.LagP99MS
	report.LagMaxMS = followerSummary.LagMaxMS

	scanPath := filepath.Join(tailDir, "scan-summary.json")
	if _, err := childCommand(ctx, "scan", "--file", walPath, "--summary", "--output", scanPath); err != nil {
		return report, err
	}
	var scan scanSummary
	if err := readJSON(scanPath, &scan); err != nil {
		return report, err
	}
	report.CLIStateScanOK = scan.Transactions == writerSummary.Transactions &&
		scan.LastLSN == writerSummary.LastCommitLSN &&
		scan.LastTxnID == writerSummary.LastTxnID

	replicaMetricsPath := filepath.Join(tailDir, "replica-metrics.json")
	if _, err := childCommand(ctx,
		"replicate",
		"--source", walPath,
		"--replica-dir", replicaDir,
		"--batch-bytes", fmt.Sprint(8<<20),
		"--summary", replicaMetricsPath,
	); err != nil {
		return report, err
	}
	var replicaResult tailreplica.ReplicaResult
	if err := readJSON(replicaMetricsPath, &replicaResult); err != nil {
		return report, err
	}
	matches, err := sameFileContent(walPath, filepath.Join(replicaDir, "replica.log"))
	if err != nil {
		return report, err
	}
	report.ReplicaCopiedPrefix = matches &&
		replicaResult.Checkpoint.AppliedTxnID == writerSummary.LastTxnID &&
		replicaResult.Checkpoint.AppliedLSN == writerSummary.LastCommitLSN
	return report, nil
}

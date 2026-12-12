package main

import (
	"fmt"

	"tailreplica"
)

func runReplicate(args []string) error {
	fs := newFlagSet("replicate")
	source := fs.String("source", "primary/wal.log", "source WAL path")
	replicaDir := fs.String("replica-dir", "replica", "replica directory")
	batch := fs.Int("batch-bytes", tailreplica.DefaultBatchBytes, "bounded read window")
	maxPayload := fs.Uint("max-payload", tailreplica.DefaultMaxPayload, "maximum frame payload")
	syncData := fs.Bool("sync", false, "fsync replica log before returning")
	summaryPath := fs.String("summary", "", "write JSON result to this path")
	if err := fs.Parse(args); err != nil {
		return err
	}
	replica, err := tailreplica.OpenReplica(*replicaDir, *source)
	if err != nil {
		return err
	}
	result, applyErr := replica.Apply(tailreplica.ReplicaOptions{
		BatchBytes: *batch,
		MaxPayload: uint32(*maxPayload),
		Sync:       *syncData,
	})
	closeErr := replica.Close()
	if applyErr != nil {
		return applyErr
	}
	if closeErr != nil {
		return closeErr
	}
	if *summaryPath != "" {
		if err := writeSummary(*summaryPath, result); err != nil {
			return err
		}
	}
	fmt.Printf("applied %d transactions, lsn=%d, bytes=%d, elapsed=%s, caught_up=%t\n",
		result.Metrics.AppliedTransactions, result.Checkpoint.AppliedLSN,
		result.Metrics.AppliedBytes, durationString(result.ElapsedNS), result.CaughtUp)
	return nil
}

func durationString(nanos int64) string {
	return fmt.Sprintf("%.3fms", float64(nanos)/1e6)
}

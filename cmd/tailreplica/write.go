package main

import (
	"fmt"
	"time"

	"tailreplica"
)

func runWrite(args []string) error {
	fs := newFlagSet("write")
	dir := fs.String("dir", ".", "primary directory containing wal.log")
	txns := fs.Int("txns", 100, "number of transactions to append")
	records := fs.Int("records", 4, "records per transaction")
	payloadBytes := fs.Int("payload-bytes", 256, "payload bytes per record")
	interval := fs.Duration("interval", 0, "delay between transactions")
	fsync := fs.Bool("fsync", false, "fsync after every transaction")
	summaryPath := fs.String("summary", "", "write JSON summary to this path")
	if err := fs.Parse(args); err != nil {
		return err
	}
	summary, err := tailreplica.WriteTransactions(tailreplica.WriteOptions{
		Dir:          *dir,
		Transactions: *txns,
		Records:      *records,
		PayloadBytes: *payloadBytes,
		Interval:     *interval,
		Fsync:        *fsync,
		SummaryPath:  *summaryPath,
	})
	if err != nil {
		return err
	}
	fmt.Printf("wrote %d transactions, last_lsn=%d, bytes=%d, elapsed=%s\n",
		summary.Transactions, summary.LastCommitLSN, summary.TotalBytes, time.Duration(summary.ElapsedNanos))
	return nil
}

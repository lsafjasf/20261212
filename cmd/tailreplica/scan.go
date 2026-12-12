package main

import (
	"encoding/json"
	"os"

	"tailreplica"
)

type scanSummary struct {
	Path               string `json:"path"`
	Transactions       int    `json:"transactions"`
	Frames             int    `json:"frames"`
	LastLSN            uint64 `json:"last_lsn"`
	LastTxnID          uint64 `json:"last_txn_id"`
	CommittedBytes     int64  `json:"committed_bytes"`
	EndBytes           int64  `json:"end_bytes"`
	PartialBytes       int64  `json:"partial_bytes"`
	DuplicateLSN       int    `json:"duplicate_lsns"`
	LSNContinuityError int    `json:"lsn_continuity_errors"`
	CompletePrefix     bool   `json:"complete_prefix"`
}

func runScan(args []string) error {
	fs := newFlagSet("scan")
	path := fs.String("file", "wal.log", "WAL path")
	summary := fs.Bool("summary", false, "print a JSON summary")
	output := fs.String("output", "", "also write the JSON summary to this path")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		*path = fs.Arg(0)
	}
	prefix, err := tailreplica.ReadPrefix(*path)
	if err != nil {
		return err
	}
	result := scanSummary{
		Path:               *path,
		Transactions:       prefix.Stats.Transactions,
		Frames:             prefix.Stats.Frames,
		LastLSN:            prefix.Stats.LastLSN,
		LastTxnID:          prefix.Stats.LastTxnID,
		CommittedBytes:     prefix.Stats.CommittedOffset,
		EndBytes:           prefix.Stats.EndOffset,
		PartialBytes:       prefix.Stats.PartialTxnBytes,
		DuplicateLSN:       prefix.Stats.DuplicateLSN,
		LSNContinuityError: prefix.Stats.LSNContinuityError,
		CompletePrefix:     prefix.Stats.CommittedOffset == prefix.Stats.EndOffset,
	}
	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if *summary || *output == "" {
		if _, err := os.Stdout.Write(data); err != nil {
			return err
		}
	}
	if *output != "" {
		return os.WriteFile(*output, data, 0o644)
	}
	return nil
}

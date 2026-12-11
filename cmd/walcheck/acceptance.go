package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"walcheck/wal"
)

// RunAcceptance executes the full deterministic WAL acceptance workload.
func RunAcceptance(options Options) (*Report, error) {
	if options.Transactions <= 0 {
		return nil, fmt.Errorf("transactions must be positive")
	}
	if options.PayloadSize <= 0 {
		return nil, fmt.Errorf("payload must be positive")
	}
	if options.V1Every <= 0 {
		options.V1Every = 4096
	}
	if options.Rounds <= 0 {
		options.Rounds = 5
	}

	workdir, err := os.MkdirTemp(".tmp", "wal-accept-*")
	if err != nil {
		workdir, err = os.MkdirTemp("", "walcheck-accept-*")
		if err != nil {
			return nil, err
		}
	}
	if !options.KeepWorkdir {
		defer os.RemoveAll(workdir)
	}

	count := options.Transactions
	payloadSize := options.PayloadSize
	payloadBytes := int64(count) * int64(payloadSize)
	framed := &bytes.Buffer{}
	offsets := make([]int64, count)
	payloads := make([][]byte, count)
	v1Expected := 0

	for i := 0; i < count; i++ {
		format := formatVersionForIndex(i, options.V1Every)
		recordVersion := recordVersionForFormat(format)
		if format == wal.FormatV1 {
			v1Expected++
		}
		payload := makePayload(i, payloadSize, recordVersion)
		payloads[i] = payload
		header := wal.Header{
			FormatVersion: format,
			RecordVersion: recordVersion,
			Flags:         wal.FlagCommitted,
			Epoch:         1,
			LSN:           uint64(i + 1),
			BatchID:       1,
			Sequence:      uint32(i),
			DataLength:    uint32(payloadSize),
		}
		frame, err := wal.EncodeFrame(header, payload)
		if err != nil {
			return nil, err
		}
		offsets[i] = int64(framed.Len())
		if _, err := framed.Write(frame); err != nil {
			return nil, err
		}
	}

	framedData := framed.Bytes()
	logPath := filepath.Join(workdir, "wal.log")
	if err := os.WriteFile(logPath, framedData, 0o644); err != nil {
		return nil, err
	}
	baselineData := buildBaseline(count, payloadSize)
	baselinePath := filepath.Join(workdir, "baseline.log")
	if err := os.WriteFile(baselinePath, baselineData, 0o644); err != nil {
		return nil, err
	}

	corruptData := bytes.Clone(framedData)
	targetOffset := offsets[0]
	corruptData[targetOffset+wal.HeaderSize] ^= 0xff
	corruptPath := filepath.Join(workdir, "wal-corrupt.log")
	if err := os.WriteFile(corruptPath, corruptData, 0o644); err != nil {
		return nil, err
	}

	recoveryStart := time.Now()
	recovery, err := wal.RecoverFile(corruptPath)
	recoverySeconds := time.Since(recoveryStart).Seconds()
	if err != nil {
		return nil, err
	}

	injected := []wal.Corruption{{Offset: targetOffset, Index: 0}}
	located := 0
	for _, wanted := range injected {
		for _, found := range recovery.Corruptions {
			if found.Offset == wanted.Offset && found.Index == wanted.Index {
				located++
				break
			}
		}
	}
	healthyExpected := count - len(injected)
	healthyRate := float64(len(recovery.Transactions)) / float64(healthyExpected)
	locationRate := float64(located) / float64(len(injected))

	corruption := recovery.Corruptions[0]
	replacementHeader := wal.Header{
		FormatVersion: wal.FormatV2,
		RecordVersion: wal.RecordV2,
		Flags:         wal.FlagCommitted,
		Epoch:         1,
		LSN:           1,
		BatchID:       1,
		Sequence:      0,
		DataLength:    uint32(payloadSize),
	}
	replacementErr := wal.ReplaceFrameFile(corruptPath, corruption.Offset, replacementHeader, payloads[0])
	repairedData, readErr := os.ReadFile(corruptPath)
	repaired := wal.RecoverBytes(repairedData)
	payloadsMatch := replacementErr == nil && readErr == nil && len(repaired.Transactions) == count
	if payloadsMatch {
		for i, transaction := range repaired.Transactions {
			if !bytes.Equal(transaction.Payload, payloads[i]) {
				payloadsMatch = false
				break
			}
		}
	}
	targetEnd := int(corruption.Offset) + corruption.Span
	neighborsUnchanged := bytes.Equal(repairedData[:corruption.Offset], framedData[:corruption.Offset]) &&
		bytes.Equal(repairedData[targetEnd:], framedData[targetEnd:])
	localReplacement := payloadsMatch && len(repaired.Corruptions) == 0 && neighborsUnchanged

	framedDuration := medianDuration(options.Rounds, func() int {
		data, err := os.ReadFile(logPath)
		if err != nil {
			panic(err)
		}
		return replayFramed(data)
	}, count)
	baselineDuration := medianDuration(options.Rounds, func() int {
		data, err := os.ReadFile(baselinePath)
		if err != nil {
			panic(err)
		}
		return replayBaseline(data)
	}, count)
	replayRate := throughputMBPS(payloadBytes, framedDuration)
	baselineRate := throughputMBPS(payloadBytes, baselineDuration)
	ratio := replayRate / baselineRate
	overheadBytes := int64(len(framedData)) - payloadBytes
	spaceOverhead := float64(overheadBytes) / float64(payloadBytes) * 100

	formatV1 := recovery.Scan.FormatCounts[wal.FormatV1]
	formatV2 := recovery.Scan.FormatCounts[wal.FormatV2]
	recordV1 := recovery.Scan.RecordCounts[wal.RecordV1]
	recordV2 := recovery.Scan.RecordCounts[wal.RecordV2]

	checks := map[string]bool{
		"corrupt_location_100":      locationRate >= 1,
		"format_versions_coexist":   formatV1 > 0 && formatV2 > 0,
		"healthy_recovery_100":      healthyRate >= 1,
		"local_replacement":         localReplacement,
		"record_versions_coexist":   recordV1 > 0 && recordV2 > 0,
		"recovery_under_20s":        recoverySeconds < 20,
		"space_overhead_under_8pct": spaceOverhead <= 8,
		"throughput_within_20pct":   ratio >= 0.8,
	}
	passed := true
	for _, ok := range checks {
		if !ok {
			passed = false
		}
	}

	return &Report{
		Transactions:           count,
		PayloadBytes:           payloadBytes,
		RecoveredTransactions:  len(recovery.Transactions),
		HealthyRecoveryRate:    healthyRate,
		CorruptBlocksLocated:   len(recovery.Corruptions),
		CorruptLocationRate:    locationRate,
		RecoverySeconds:        recoverySeconds,
		SpaceOverheadPercent:   spaceOverhead,
		ReplayMBPerSecond:      replayRate,
		BaselineMBPerSecond:    baselineRate,
		ThroughputRatio:        ratio,
		FormatV1Blocks:         formatV1,
		FormatV2Blocks:         formatV2,
		RecordV1Blocks:         recordV1,
		RecordV2Blocks:         recordV2,
		ReplacementRecoveredTx: len(repaired.Transactions),
		LocalReplacement:       localReplacement,
		Checks:                 checks,
		Passed:                 passed,
	}, nil
}

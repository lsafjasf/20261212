package main

import (
	"encoding/binary"
	"sort"
	"time"

	"walcheck/wal"
)

// Options controls the reproducible WAL acceptance workload.
type Options struct {
	Transactions int
	PayloadSize  int
	V1Every      int
	Rounds       int
	JSONPath     string
	KeepWorkdir  bool
}

// Report is the machine-readable acceptance evidence.
type Report struct {
	Transactions           int             `json:"transactions"`
	PayloadBytes           int64           `json:"payload_bytes"`
	RecoveredTransactions  int             `json:"recovered_transactions"`
	HealthyRecoveryRate    float64         `json:"healthy_recovery_rate"`
	CorruptBlocksLocated   int             `json:"corrupt_blocks_located"`
	CorruptLocationRate    float64         `json:"corrupt_location_rate"`
	RecoverySeconds        float64         `json:"recovery_seconds"`
	SpaceOverheadPercent   float64         `json:"space_overhead_percent"`
	ReplayMBPerSecond      float64         `json:"replay_mb_per_second"`
	BaselineMBPerSecond    float64         `json:"baseline_mb_per_second"`
	ThroughputRatio        float64         `json:"throughput_ratio"`
	FormatV1Blocks         int             `json:"format_v1_blocks"`
	FormatV2Blocks         int             `json:"format_v2_blocks"`
	RecordV1Blocks         int             `json:"record_v1_blocks"`
	RecordV2Blocks         int             `json:"record_v2_blocks"`
	ReplacementRecoveredTx int             `json:"replacement_recovered_transactions"`
	LocalReplacement       bool            `json:"local_replacement"`
	Checks                 map[string]bool `json:"checks"`
	Passed                 bool            `json:"passed"`
}

const baselineHeaderSize = 25

func makePayload(index, size int, recordVersion byte) []byte {
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte(index*37 + i*11 + (i >> 2))
	}
	payload[0] = recordVersion
	return payload
}

func formatVersionForIndex(index, every int) byte {
	if every > 0 && index%every == 0 {
		return wal.FormatV1
	}
	return wal.FormatV2
}

func recordVersionForFormat(format byte) byte {
	if format == wal.FormatV1 {
		return wal.RecordV1
	}
	return wal.RecordV2
}

func buildBaseline(count, payloadSize int) []byte {
	total := count * (baselineHeaderSize + payloadSize)
	data := make([]byte, 0, total)
	prefix := make([]byte, baselineHeaderSize)
	for i := 0; i < count; i++ {
		payload := makePayload(i, payloadSize, wal.RecordV2)
		binary.LittleEndian.PutUint64(prefix[0:8], uint64(i+1))
		binary.LittleEndian.PutUint64(prefix[8:16], 1)
		binary.LittleEndian.PutUint32(prefix[16:20], uint32(i))
		prefix[20] = wal.RecordV2
		binary.LittleEndian.PutUint32(prefix[21:25], uint32(payloadSize))
		data = append(data, prefix...)
		data = append(data, payload...)
	}
	return data
}

func replayFramed(data []byte) int {
	recovery := wal.RecoverBytes(data)
	return len(recovery.Transactions) + len(recovery.Corruptions)
}

func replayBaseline(data []byte) int {
	records := make(map[uint64][]byte)
	pos := 0
	for pos < len(data) {
		if len(data)-pos < baselineHeaderSize {
			break
		}
		lsn := binary.LittleEndian.Uint64(data[pos : pos+8])
		payloadLength := int(binary.LittleEndian.Uint32(data[pos+21 : pos+25]))
		recordEnd := pos + baselineHeaderSize + payloadLength
		if payloadLength > wal.MaxPayloadSize || recordEnd > len(data) {
			break
		}
		payload := data[pos+baselineHeaderSize : recordEnd]
		owned := make([]byte, payloadLength)
		copy(owned, payload)
		records[lsn] = owned
		pos = recordEnd
	}
	return len(records)
}

func medianDuration(rounds int, work func() int, expected int) time.Duration {
	durations := make([]time.Duration, 0, rounds)
	for r := 0; r < rounds; r++ {
		start := time.Now()
		got := work()
		elapsed := time.Since(start)
		if got != expected {
			panic("benchmark replay returned unexpected record count")
		}
		durations = append(durations, elapsed)
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	return durations[len(durations)/2]
}

func throughputMBPS(payloadBytes int64, elapsed time.Duration) float64 {
	return float64(payloadBytes) / elapsed.Seconds() / 1_000_000
}

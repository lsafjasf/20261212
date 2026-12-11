package bench

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"math"
	"os"
	"path/filepath"
	"sort"
)

func contentHash(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

func makePayload(label string, size int, seed int64) []byte {
	payload := make([]byte, size)
	copy(payload, label)
	hash := fnv.New64a()
	_, _ = hash.Write([]byte(label))
	state := hash.Sum64() ^ uint64(seed)
	if state == 0 {
		state = 0x9e3779b97f4a7c15
	}
	for i := len(label); i < len(payload); i++ {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		payload[i] = byte(state)
	}
	return payload
}

func blockIDs(root string) (int, int64, error) {
	entries, err := os.ReadDir(filepath.Join(root, "blocks"))
	if err != nil {
		return 0, 0, err
	}
	var count int
	var bytes int64
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".blk" {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return 0, 0, err
		}
		count++
		bytes += info.Size()
	}
	return count, bytes, nil
}

func percentileSorted(values []float64, q float64) float64 {
	if len(values) == 0 {
		return 0
	}
	if q <= 0 {
		return values[0]
	}
	if q >= 1 {
		return values[len(values)-1]
	}
	position := q * float64(len(values)-1)
	lower := int(math.Floor(position))
	upper := int(math.Ceil(position))
	if lower == upper {
		return values[lower]
	}
	weight := position - float64(lower)
	return values[lower]*(1-weight) + values[upper]*weight
}

func summarizeLatency(samples []float64) Latency {
	if len(samples) == 0 {
		return Latency{}
	}
	sorted := append([]float64(nil), samples...)
	sort.Float64s(sorted)
	var total float64
	for _, value := range sorted {
		total += value
	}
	return Latency{
		Count:  len(sorted),
		P50MS:  percentileSorted(sorted, 0.50),
		P95MS:  percentileSorted(sorted, 0.95),
		P99MS:  percentileSorted(sorted, 0.99),
		MaxMS:  sorted[len(sorted)-1],
		MeanMS: total / float64(len(sorted)),
	}
}

func throughputFor(elapsedSeconds float64, cycles int64, bytes int64) Throughput {
	if elapsedSeconds <= 0 {
		return Throughput{}
	}
	ops := float64(cycles) / elapsedSeconds
	bytesPerSecond := float64(bytes) / elapsedSeconds
	return Throughput{
		ElapsedSeconds:     elapsedSeconds,
		Cycles:             cycles,
		OpsPerSecond:       ops,
		BytesPerSecond:     bytesPerSecond,
		MegaBytesPerSecond: bytesPerSecond / (1 << 20),
	}
}

func fmtKey(prefix string, index int) string {
	return fmt.Sprintf("%s-%05d", prefix, index)
}

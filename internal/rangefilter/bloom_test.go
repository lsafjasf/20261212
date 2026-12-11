package rangefilter

import (
	"fmt"
	"math/rand"
	"testing"
)

func TestBloomExistingKeysNeverNegative(t *testing.T) {
	const keyCount = 20_000
	bloom, err := NewBloom(keyCount, 0.02)
	if err != nil {
		t.Fatalf("NewBloom: %v", err)
	}
	keys := make([][]byte, keyCount)
	for id := 0; id < keyCount; id++ {
		key := []byte(fmt.Sprintf("existing-%08d", id))
		keys[id] = key
		bloom.Add(key)
	}
	for _, key := range keys {
		if !bloom.Contains(key) {
			t.Fatalf("existing key %q was rejected by Bloom", key)
		}
	}
}

func TestBloomObservedFalsePositiveBudget(t *testing.T) {
	const keyCount = 100_000
	const probes = 100_000
	bloom, err := NewBloom(keyCount, 0.02)
	if err != nil {
		t.Fatalf("NewBloom: %v", err)
	}
	for id := 0; id < keyCount; id++ {
		bloom.Add([]byte(fmt.Sprintf("key-%012d", id)))
	}

	rng := rand.New(rand.NewSource(82745))
	falsePositives := 0
	for probe := 0; probe < probes; probe++ {
		key := []byte(fmt.Sprintf("absent-%012d-%d", rng.Int63(), probe))
		if bloom.Contains(key) {
			falsePositives++
		}
	}
	observed := float64(falsePositives) / probes
	if observed >= 0.03 {
		t.Fatalf("observed FPR %.4f >= 3%% (false positives=%d)", observed, falsePositives)
	}
	if estimated := bloom.FalsePositiveEstimate(); estimated > 0.025 {
		t.Fatalf("theoretical FPR %.4f unexpectedly high", estimated)
	}
}

func TestBloomWithParametersRejectsKnownKeys(t *testing.T) {
	bloom := NewBloomWithParameters(10, 128, 4)
	for id := 0; id < 10; id++ {
		key := []byte(fmt.Sprintf("k%d", id))
		bloom.Add(key)
		if !bloom.Contains(key) {
			t.Fatalf("key %s missing", key)
		}
	}
	if bloom.MemoryBytes() != 16 {
		t.Fatalf("MemoryBytes = %d, want 16", bloom.MemoryBytes())
	}
}

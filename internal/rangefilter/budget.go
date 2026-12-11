package rangefilter

import (
	"errors"
	"math"
)

const (
	wordBits           = 64
	filterHeaderBytes  = 256
	maxHashProbes      = 24
	DefaultMemoryLimit = 192 << 20
	minBudgetFPR       = 1e-7
	maxBudgetFPR       = 0.5
	defaultTargetFPR   = 0.02
)

var (
	ErrEmptySegment      = errors.New("rangefilter: empty segment")
	ErrBudgetUnavailable = errors.New("rangefilter: budget cannot fit memory limit")
	ErrInvalidBudget     = errors.New("rangefilter: invalid false-positive budget")
)

type Budget struct {
	TargetFPR        float64 `json:"target_fpr"`
	Generation       uint64  `json:"generation"`
	MemoryLimitBytes int     `json:"memory_limit_bytes"`
}

func DefaultBudget() Budget {
	return Budget{
		TargetFPR:        defaultTargetFPR,
		Generation:       1,
		MemoryLimitBytes: DefaultMemoryLimit,
	}
}

func ValidateTargetFPR(target float64) error {
	if math.IsNaN(target) || math.IsInf(target, 0) || target < minBudgetFPR || target > maxBudgetFPR {
		return ErrInvalidBudget
	}
	return nil
}

func (budget Budget) validate() error {
	return ValidateTargetFPR(budget.TargetFPR)
}

func (budget Budget) WithTarget(target float64) (Budget, error) {
	if err := ValidateTargetFPR(target); err != nil {
		return budget, err
	}
	budget.TargetFPR = target
	budget.Generation++
	if budget.MemoryLimitBytes <= 0 {
		budget.MemoryLimitBytes = DefaultMemoryLimit
	}
	return budget, nil
}

type Parameters struct {
	Keys              int     `json:"keys"`
	RequestedFPR      float64 `json:"requested_fpr"`
	HashCount         int     `json:"hash_count"`
	BitCount          uint64  `json:"bit_count"`
	WordCount         int     `json:"word_count"`
	BloomBytes        int     `json:"bloom_bytes"`
	HeaderBytes       int     `json:"header_bytes"`
	TotalBytes        int     `json:"total_bytes"`
	TheoreticalFPR    float64 `json:"theoretical_fpr"`
	MemoryConstrained bool    `json:"memory_constrained"`
}

func roundedBitCount(rawBits float64) uint64 {
	if rawBits <= 0 || math.IsNaN(rawBits) || math.IsInf(rawBits, 0) {
		return wordBits
	}
	words := uint64(math.Ceil(rawBits / wordBits))
	if words < 1 {
		words = 1
	}
	return words * wordBits
}

func bloomFPR(keyCount int, bitCount uint64, probeCount int) float64 {
	if keyCount <= 0 || bitCount == 0 || probeCount <= 0 {
		return 1
	}
	exponent := -float64(probeCount) * float64(keyCount) / float64(bitCount)
	return math.Pow(1-math.Exp(exponent), float64(probeCount))
}

func PlanParameters(keyCount int, targetFPR float64, memoryLimitBytes int, segmentCount int) (Parameters, error) {
	if keyCount <= 0 {
		return Parameters{}, ErrEmptySegment
	}
	if err := ValidateTargetFPR(targetFPR); err != nil {
		return Parameters{}, err
	}
	if segmentCount <= 0 {
		segmentCount = 1
	}

	perSegmentBloomLimit := 0
	if memoryLimitBytes > 0 {
		overhead := segmentCount * filterHeaderBytes
		available := memoryLimitBytes - overhead
		if available < 0 {
			return Parameters{}, ErrBudgetUnavailable
		}
		perSegmentBloomLimit = available / segmentCount
	}

	rawBits := -float64(keyCount) * math.Log(targetFPR) / (math.Ln2 * math.Ln2)
	bitCount := roundedBitCount(rawBits)
	memoryConstrained := false

	if perSegmentBloomLimit > 0 {
		maxBits := (uint64(perSegmentBloomLimit) * 8 / wordBits) * wordBits
		if maxBits < wordBits {
			maxBits = wordBits
		}
		if bitCount > maxBits {
			bitCount = maxBits
			memoryConstrained = true
		}
	}

	probeCount := int(math.Round(float64(bitCount) / float64(keyCount) * math.Ln2))
	if probeCount < 1 {
		probeCount = 1
	}
	if probeCount > maxHashProbes {
		probeCount = maxHashProbes
	}

	bloomBytes := int(bitCount / wordBits * 8)
	totalBytes := bloomBytes + filterHeaderBytes
	theoreticalFPR := bloomFPR(keyCount, bitCount, probeCount)

	return Parameters{
		Keys:              keyCount,
		RequestedFPR:      targetFPR,
		HashCount:         probeCount,
		BitCount:          bitCount,
		WordCount:         int(bitCount / wordBits),
		BloomBytes:        bloomBytes,
		HeaderBytes:       filterHeaderBytes,
		TotalBytes:        totalBytes,
		TheoreticalFPR:    theoreticalFPR,
		MemoryConstrained: memoryConstrained,
	}, nil
}

type SegmentPlan struct {
	Index int
	Keys  int
}

func distributeParameters(segments []SegmentPlan, budget Budget) ([]Parameters, error) {
	plans := make([]Parameters, len(segments))
	for index, segment := range segments {
		plan, err := PlanParameters(segment.Keys, budget.TargetFPR, budget.MemoryLimitBytes, len(segments))
		if err != nil {
			return nil, err
		}
		plans[index] = plan
	}
	return plans, nil
}

package rangefilter

type Bloom struct {
	words      []uint64
	keyCount   int
	probeCount int
}

func NewBloom(keyCount int, targetFPR float64) (*Bloom, error) {
	plan, err := PlanParameters(keyCount, targetFPR, 0, 1)
	if err != nil {
		return nil, err
	}
	return NewBloomWithParameters(keyCount, int(plan.BitCount), plan.HashCount), nil
}

func NewBloomWithParameters(keyCount, bitCount, probeCount int) *Bloom {
	if keyCount < 0 {
		keyCount = 0
	}
	if bitCount < wordBits {
		bitCount = wordBits
	}
	if probeCount < 1 {
		probeCount = 1
	}
	if probeCount > maxHashProbes {
		probeCount = maxHashProbes
	}
	wordCount := (bitCount + wordBits - 1) / wordBits
	return &Bloom{
		words:      make([]uint64, wordCount),
		keyCount:   keyCount,
		probeCount: probeCount,
	}
}

func (bloom *Bloom) Add(key []byte) {
	pair := newHashPair(key)
	pair.set(bloom.words, bloom.probeCount)
}

func (bloom *Bloom) Contains(key []byte) bool {
	pair := newHashPair(key)
	return pair.has(bloom.words, bloom.probeCount)
}

func (bloom *Bloom) MemoryBytes() int {
	return len(bloom.words) * 8
}

func (bloom *Bloom) Parameters() Parameters {
	bitCount := uint64(len(bloom.words) * wordBits)
	return Parameters{
		Keys:           bloom.keyCount,
		HashCount:      bloom.probeCount,
		BitCount:       bitCount,
		WordCount:      len(bloom.words),
		BloomBytes:     bloom.MemoryBytes(),
		TheoreticalFPR: bloom.FalsePositiveEstimate(),
	}
}

func (bloom *Bloom) FalsePositiveEstimate() float64 {
	bitCount := uint64(len(bloom.words) * wordBits)
	return bloomFPR(bloom.keyCount, bitCount, bloom.probeCount)
}

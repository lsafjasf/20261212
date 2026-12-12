package lsm

type prefixStats struct {
	prefixBytes int
	prefixes    map[uint64]struct{}
	keys        uint64
	keyBytes    uint64
}

func newPrefixStats(prefixBytes int) *prefixStats {
	return &prefixStats{
		prefixBytes: prefixBytes,
		prefixes:    make(map[uint64]struct{}),
	}
}

func (p *prefixStats) observe(key []byte) {
	p.keys++
	p.keyBytes += uint64(len(key))
	if len(p.prefixes) < 1<<20 {
		p.prefixes[prefixID(key, p.prefixBytes)] = struct{}{}
	}
}

func (p *prefixStats) distinct() int {
	return len(p.prefixes)
}

func (p *prefixStats) averageKeyBytes() float64 {
	if p.keys == 0 {
		return 0
	}
	return float64(p.keyBytes) / float64(p.keys)
}

func (p *prefixStats) highCardinality(minPrefixes, maxAverageKeyBytes int) bool {
	if p.distinct() < minPrefixes {
		return false
	}
	return p.averageKeyBytes() <= float64(maxAverageKeyBytes)
}

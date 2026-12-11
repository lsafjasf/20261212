package rangefilter

const (
	hashPrime64   = 0x100000001b3
	hashSeedOne   = 0x9e3779b97f4a7c15
	hashSeedTwo   = 0xbf58476d1ce4e5b9
	hashMixerSalt = 0x94d049bb133111eb
)

func mixUint64(value uint64) uint64 {
	value += hashMixerSalt
	value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9
	value = (value ^ (value >> 27)) * 0x94d049bb133111eb
	return value ^ (value >> 31)
}

func hashBytes(key []byte, seed uint64) uint64 {
	hash := seed
	for _, byteValue := range key {
		hash ^= uint64(byteValue)
		hash *= hashPrime64
	}
	return mixUint64(hash)
}

type hashPair struct {
	first  uint64
	second uint64
}

func newHashPair(key []byte) hashPair {
	return hashPair{
		first:  hashBytes(key, hashSeedOne),
		second: hashBytes(key, hashSeedTwo) | 1,
	}
}

func (pair hashPair) position(probe uint64, bitCount uint64) uint64 {
	return (pair.first + probe*pair.second) % bitCount
}

func (pair hashPair) set(words []uint64, probeCount int) {
	bitCount := uint64(len(words) * wordBits)
	for probe := 0; probe < probeCount; probe++ {
		position := pair.position(uint64(probe), bitCount)
		words[position>>6] |= 1 << (position & 63)
	}
}

func (pair hashPair) has(words []uint64, probeCount int) bool {
	bitCount := uint64(len(words) * wordBits)
	for probe := 0; probe < probeCount; probe++ {
		position := pair.position(uint64(probe), bitCount)
		if words[position>>6]&(1<<(position&63)) == 0 {
			return false
		}
	}
	return true
}

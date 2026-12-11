package content

import "encoding/binary"

const splitmixGolden = uint64(0x9e3779b97f4a7c15)

func nextPattern(state uint64) (uint64, uint64) {
	state += splitmixGolden
	z := state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return state, z ^ (z >> 31)
}

// Fill writes deterministic bytes without using the Go heap.
func Fill(data []byte, seed uint64) {
	state := seed
	var word [8]byte
	for len(data) >= 8 {
		var value uint64
		state, value = nextPattern(state)
		binary.LittleEndian.PutUint64(word[:], value)
		copy(data[:8], word[:])
		data = data[8:]
	}
	if len(data) > 0 {
		var value uint64
		state, value = nextPattern(state)
		binary.LittleEndian.PutUint64(word[:], value)
		copy(data, word[:len(data)])
	}
}

// Verify checks every byte written by Fill.
func Verify(data []byte, seed uint64) bool {
	state := seed
	var word [8]byte
	for len(data) >= 8 {
		var value uint64
		state, value = nextPattern(state)
		binary.LittleEndian.PutUint64(word[:], value)
		for i := 0; i < 8; i++ {
			if data[i] != word[i] {
				return false
			}
		}
		data = data[8:]
	}
	if len(data) > 0 {
		var value uint64
		state, value = nextPattern(state)
		binary.LittleEndian.PutUint64(word[:], value)
		for i := range data {
			if data[i] != word[i] {
				return false
			}
		}
	}
	return true
}

// Checksum is FNV-1a over the full object payload.
func Checksum(data []byte) uint64 {
	hash := uint64(14695981039346656037)
	for _, b := range data {
		hash ^= uint64(b)
		hash *= 1099511628211
	}
	return hash
}

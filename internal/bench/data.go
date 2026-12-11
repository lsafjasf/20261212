package bench

import (
	"encoding/binary"
)

func layerData(index int, size int) []byte {
	data := make([]byte, size)
	binary.BigEndian.PutUint64(data[:8], uint64(index)+1)
	state := uint64(index)*0x9e3779b97f4a7c15 + 0x6a09e667f3bcc909
	for offset := 8; offset < len(data); offset++ {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		data[offset] = byte(state)
	}
	return data
}

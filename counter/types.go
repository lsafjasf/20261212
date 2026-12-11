package counter

import (
	"errors"
	"fmt"
)

const ShardCount = 256

var (
	ErrOverflow       = errors.New("counter overflow")
	ErrClosed         = errors.New("gateway is closed")
	ErrNotReady       = errors.New("migration target is not ready")
	ErrGenerationGap  = errors.New("migration generation gap")
	ErrSequenceGap    = errors.New("migration sequence gap")
	ErrDigestMismatch = errors.New("source and target digests differ")
)

type Update struct {
	Key   string
	Delta int64
}

type Snapshot struct {
	Shard  uint16
	Seq    uint64
	Values map[string]int64
}

// Generation is an atomic batch of increments captured between two syncs.
// Deltas are commutative, so a generation only needs one entry per key.
type Generation struct {
	ID     uint64
	Shard  uint16
	ToSeq  uint64
	Deltas map[string]int64
	Exact  map[string][]int64
}

type Digest struct {
	Entries int64
	Sum     int64
	Seq     uint64
	Hash    [32]byte
}

func (d Digest) Equal(other Digest) bool {
	return d.Entries == other.Entries &&
		d.Sum == other.Sum &&
		d.Seq == other.Seq &&
		d.Hash == other.Hash
}

func (d Digest) String() string {
	return fmt.Sprintf("entries=%d sum=%d seq=%d hash=%x", d.Entries, d.Sum, d.Seq, d.Hash[:8])
}

func shardFor(key string) uint16 {
	const offset32 = uint32(2166136261)
	const prime32 = uint32(16777619)
	h := offset32
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= prime32
	}
	return uint16(h % ShardCount)
}

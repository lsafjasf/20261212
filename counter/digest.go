package counter

import (
	"crypto/sha256"
	"encoding/binary"
	"sort"
	"sync"
)

type shardDigest struct {
	entries int64
	sum     int64
	seq     uint64
	hash    [32]byte
}

func digestShard(sh *shard, index uint16) (shardDigest, error) {
	sh.mu.RLock()
	keys := make([]string, 0, len(sh.values))
	for key := range sh.values {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	h := sha256.New()
	var buf [8]byte
	binary.LittleEndian.PutUint16(buf[:2], index)
	_, _ = h.Write(buf[:2])

	var result shardDigest
	for _, key := range keys {
		value := sh.values[key]
		binary.LittleEndian.PutUint64(buf[:], uint64(len(key)))
		_, _ = h.Write(buf[:])
		_, _ = h.Write([]byte(key))
		binary.LittleEndian.PutUint64(buf[:], uint64(value))
		_, _ = h.Write(buf[:])

		sum, ok := addInt64(result.sum, value)
		if !ok {
			sh.mu.RUnlock()
			return shardDigest{}, ErrOverflow
		}
		result.sum = sum
		result.entries++
	}
	binary.LittleEndian.PutUint64(buf[:], sh.seq)
	_, _ = h.Write(buf[:])
	result.seq = sh.seq
	copy(result.hash[:], h.Sum(nil))
	sh.mu.RUnlock()
	return result, nil
}

func (s *Store) Digest() (Digest, error) {
	parts := make([]shardDigest, ShardCount)
	errs := make([]error, ShardCount)
	var wg sync.WaitGroup
	for i := uint16(0); i < ShardCount; i++ {
		wg.Add(1)
		go func(index uint16) {
			defer wg.Done()
			parts[index], errs[index] = digestShard(&s.shards[index], index)
		}(i)
	}
	wg.Wait()

	var result Digest
	h := sha256.New()
	var shardBuf [2]byte
	for i := uint16(0); i < ShardCount; i++ {
		if errs[i] != nil {
			return Digest{}, errs[i]
		}
		part := parts[i]
		entries, ok := addInt64(result.Entries, part.entries)
		if !ok {
			return Digest{}, ErrOverflow
		}
		sum, ok := addInt64(result.Sum, part.sum)
		if !ok {
			return Digest{}, ErrOverflow
		}
		result.Entries = entries
		result.Sum = sum
		result.Seq ^= part.seq
		binary.LittleEndian.PutUint16(shardBuf[:], i)
		_, _ = h.Write(shardBuf[:])
		_, _ = h.Write(part.hash[:])
	}
	copy(result.Hash[:], h.Sum(nil))
	return result, nil
}

func VerifyEqual(source, target *Store) error {
	want, err := source.Digest()
	if err != nil {
		return err
	}
	got, err := target.Digest()
	if err != nil {
		return err
	}
	if !want.Equal(got) {
		return ErrDigestMismatch
	}
	return nil
}

func (s *Store) BaseBytes() int64 {
	var total int64
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.RLock()
		for key := range sh.values {
			total += int64(len(key)) + 8
		}
		sh.mu.RUnlock()
	}
	return total
}

// MigrationBytes estimates retained migration metadata on the source cluster.
// It excludes the destination copy and counts compact, per-key dirty deltas.
func (s *Store) MigrationBytes() int64 {
	const shardMetadataBytes = 16
	return int64(ShardCount*shardMetadataBytes) + s.dirtyBytes.Load()
}

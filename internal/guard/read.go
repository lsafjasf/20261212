package guard

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"

	"tierguard/internal/catalog"
)

var ErrCorruptBlock = errors.New("block checksum mismatch")

type Corruption struct {
	File     string         `json:"file"`
	Block    int            `json:"block"`
	Offset   int64          `json:"offset"`
	Length   int            `json:"length"`
	Expected catalog.Digest `json:"expected"`
	Actual   catalog.Digest `json:"actual"`
}

func (corruption Corruption) Error() string {
	return fmt.Sprintf("%s: block %d at offset %d is corrupt (want %x, got %x)",
		corruption.File, corruption.Block, corruption.Offset,
		corruption.Expected[:6], corruption.Actual[:6])
}

type CorruptError struct {
	Corruption
}

func (err *CorruptError) Error() string {
	return err.Corruption.Error()
}

func (err *CorruptError) Unwrap() error {
	return ErrCorruptBlock
}

// ReadAt verifies every block it takes from disk before copying any of that
// block into dst. Cached blocks were verified before insertion. Background
// coverage never weakens this guarantee.
func (guard *Guard) ReadAt(ctx context.Context, file *File, dst []byte, offset int64) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	if offset < 0 {
		return 0, fmt.Errorf("negative read offset")
	}
	if offset >= file.Size() {
		return 0, io.EOF
	}
	if guard.isClosed() {
		return 0, ErrClosed
	}

	total := 0
	for total < len(dst) && offset < file.Size() {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		block := int(offset / int64(file.index.BlockSize))
		within := int(offset % int64(file.index.BlockSize))
		blockLength := file.index.BlockLength(block)
		if blockLength <= within {
			return total, io.ErrUnexpectedEOF
		}
		blockData, err := guard.verifiedBlock(ctx, file, block)
		if err != nil {
			return total, err
		}
		count := min(len(dst)-total, blockLength-within)
		copy(dst[total:total+count], blockData[within:within+count])
		total += count
		offset += int64(count)
		guard.counters.readBytes.Add(uint64(count))
		guard.counters.readBlocks.Add(1)
	}
	if total < len(dst) {
		return total, io.EOF
	}
	return total, nil
}

func (guard *Guard) verifiedBlock(ctx context.Context, file *File, block int) ([]byte, error) {
	key := blockKey{fileID: file.id, block: block}
	if data, ok := guard.cache.get(key); ok {
		return data, nil
	}

	length := file.index.BlockLength(block)
	data := make([]byte, length)
	count, err := file.data.ReadAt(data, int64(block)*int64(file.index.BlockSize))
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("read %s block %d: %w", file.path, block, err)
	}
	if count != length {
		return nil, fmt.Errorf("read %s block %d: %w", file.path, block, io.ErrUnexpectedEOF)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	guard.counters.readChecks.Add(1)
	actual := catalog.Digest(sha256.Sum256(data))
	if actual != file.index.Digests[block] {
		guard.counters.readCorruptions.Add(1)
		return nil, &CorruptError{Corruption: Corruption{
			File:     file.path,
			Block:    block,
			Offset:   int64(block) * int64(file.index.BlockSize),
			Length:   length,
			Expected: file.index.Digests[block],
			Actual:   actual,
		}}
	}
	guard.cache.put(key, data)
	return data, nil
}

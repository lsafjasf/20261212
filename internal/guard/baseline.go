package guard

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"tierguard/internal/catalog"
)

type baselineResult struct {
	blocks      int
	bytes       int64
	corruptions []Corruption
	err         error
}

// BaselineScan verifies every block without the shared budget or worker pool.
// It exists for throughput comparisons and is not part of the serving path.
func (guard *Guard) BaselineScan(ctx context.Context, files []*File, workers int) (ScanResult, error) {
	started := time.Now()
	if workers < 1 {
		workers = 1
	}
	result := ScanResult{Files: len(files), Coverage: 1}
	for _, file := range files {
		result.SelectedBlocks += file.BlockCount()
		result.SelectedBytes += file.Size()
	}
	if len(files) == 0 {
		result.DurationNanos = time.Since(started).Nanoseconds()
		return result, nil
	}

	jobs := make(chan *File, workers)
	results := make(chan baselineResult, workers)
	var group sync.WaitGroup
	group.Add(workers)
	for range workers {
		go func() {
			defer group.Done()
			buffer := make([]byte, guard.cfg.BlockSize)
			for file := range jobs {
				results <- verifyDirectFile(ctx, file, buffer)
			}
		}()
	}
	go func() {
		defer close(jobs)
		for _, file := range files {
			select {
			case jobs <- file:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() {
		group.Wait()
		close(results)
	}()

	var firstErr error
	for one := range results {
		result.VerifiedBlocks += one.blocks
		result.VerifiedBytes += one.bytes
		result.Corruptions = append(result.Corruptions, one.corruptions...)
		if firstErr == nil && one.err != nil {
			firstErr = one.err
		}
	}
	if firstErr == nil {
		firstErr = ctx.Err()
	}
	result.DurationNanos = time.Since(started).Nanoseconds()
	return result, firstErr
}

func verifyDirectFile(ctx context.Context, file *File, buffer []byte) baselineResult {
	result := baselineResult{}
	for block := 0; block < file.BlockCount(); block++ {
		if err := ctx.Err(); err != nil {
			result.err = err
			return result
		}
		length := file.index.BlockLength(block)
		chunk := buffer[:length]
		count, err := file.data.ReadAt(chunk, int64(block)*int64(file.index.BlockSize))
		if err != nil && !errors.Is(err, io.EOF) {
			result.err = fmt.Errorf("baseline %s block %d: %w", file.path, block, err)
			return result
		}
		if count != length {
			result.err = fmt.Errorf("baseline %s block %d: %w", file.path, block, io.ErrUnexpectedEOF)
			return result
		}
		result.blocks++
		result.bytes += int64(length)
		actual := catalog.Digest(sha256.Sum256(chunk))
		if actual != file.index.Digests[block] {
			result.corruptions = append(result.corruptions, Corruption{
				File:     file.path,
				Block:    block,
				Offset:   int64(block) * int64(file.index.BlockSize),
				Length:   length,
				Expected: file.index.Digests[block],
				Actual:   actual,
			})
		}
	}
	return result
}

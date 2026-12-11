package guard

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"sync"
	"time"

	"tierguard/internal/catalog"
)

type ScanResult struct {
	Files          int          `json:"files"`
	Coverage       float64      `json:"coverage"`
	SelectedBlocks int          `json:"selected_blocks"`
	SelectedBytes  int64        `json:"selected_bytes"`
	VerifiedBlocks int          `json:"verified_blocks"`
	VerifiedBytes  int64        `json:"verified_bytes"`
	Corruptions    []Corruption `json:"corruptions,omitempty"`
	DurationNanos  int64        `json:"duration_nanos"`
}

type scrubTask struct {
	query      *scrubQuery
	file       *File
	startBlock int
	blockCount int
}

type scrubQuery struct {
	ctx      context.Context
	seed     uint64
	coverage float64
	tasks    sync.WaitGroup
	mu       sync.Mutex
	result   ScanResult
	firstErr error
}

func (query *scrubQuery) addCorruption(corruption Corruption) {
	query.mu.Lock()
	query.result.Corruptions = append(query.result.Corruptions, corruption)
	query.mu.Unlock()
}

func (query *scrubQuery) fail(err error) {
	if err == nil {
		return
	}
	query.mu.Lock()
	if query.firstErr == nil {
		query.firstErr = err
	}
	query.mu.Unlock()
}

func (query *scrubQuery) verified(blocks int, bytes int64) {
	query.mu.Lock()
	query.result.VerifiedBlocks += blocks
	query.result.VerifiedBytes += bytes
	query.mu.Unlock()
}

// Scrub schedules a sampled verification pass for files. Every invocation
// snapshots the tier's coverage and competes for the single Guard-wide I/O
// budget, so launching more bulk queries does not multiply background traffic.
func (guard *Guard) Scrub(ctx context.Context, files []*File, tier Tier, seed uint64) (ScanResult, error) {
	if err := guard.beginScrub(); err != nil {
		return ScanResult{}, err
	}
	defer guard.scrubs.Done()
	guard.counters.queries.Add(1)

	started := time.Now()
	query := &scrubQuery{
		ctx:      ctx,
		seed:     seed,
		coverage: guard.Coverage(tier),
		result: ScanResult{
			Files:    len(files),
			Coverage: guard.Coverage(tier),
		},
	}
	guard.submitScan(query, files)
	query.tasks.Wait()

	query.mu.Lock()
	query.result.DurationNanos = time.Since(started).Nanoseconds()
	sort.Slice(query.result.Corruptions, func(left, right int) bool {
		one, two := query.result.Corruptions[left], query.result.Corruptions[right]
		if one.File != two.File {
			return one.File < two.File
		}
		return one.Block < two.Block
	})
	result, firstErr := query.result, query.firstErr
	query.mu.Unlock()
	return result, firstErr
}

func (guard *Guard) submitScan(query *scrubQuery, files []*File) {
	maxTaskBytes := min(guard.cfg.IOBurstBytes, int64(8<<20))
	totalBlocks := 0
	for _, file := range files {
		totalBlocks += file.BlockCount()
	}
	if totalBlocks == 0 {
		return
	}
	targetBlocks := int(math.Floor(float64(totalBlocks) * query.coverage))
	assignedBlocks := 0
	consumedBlocks := int64(0)
	for _, file := range files {
		n := file.BlockCount()
		if n == 0 {
			continue
		}
		consumedBlocks += int64(n)
		boundary := int(int64(targetBlocks) * consumedBlocks / int64(totalBlocks))
		count := max(0, min(n, boundary-assignedBlocks))
		assignedBlocks = boundary
		if count == 0 {
			continue
		}
		start := 0
		if count < n {
			start = int(splitmix64(query.seed^file.id) % uint64(n))
		}
		query.mu.Lock()
		query.result.SelectedBlocks += count
		query.result.SelectedBytes += selectedBytes(file, start, count)
		query.mu.Unlock()

		chunkBlocks := max(1, int(maxTaskBytes)/file.index.BlockSize)
		for _, segment := range wrapSegments(start, count, n) {
			for block := segment.start; block < segment.start+segment.count; block += chunkBlocks {
				size := min(chunkBlocks, segment.start+segment.count-block)
				task := scrubTask{
					query:      query,
					file:       file,
					startBlock: block,
					blockCount: size,
				}
				query.tasks.Add(1)
				select {
				case guard.tasks <- task:
				case <-query.ctx.Done():
					query.tasks.Done()
					query.fail(query.ctx.Err())
					return
				}
			}
		}
	}
}

type blockSegment struct {
	start int
	count int
}

func wrapSegments(start, count, total int) []blockSegment {
	if count <= 0 || total <= 0 {
		return nil
	}
	if start+count <= total {
		return []blockSegment{{start: start, count: count}}
	}
	first := total - start
	return []blockSegment{
		{start: start, count: first},
		{start: 0, count: count - first},
	}
}

func selectedBytes(file *File, start, count int) int64 {
	var total int64
	for _, segment := range wrapSegments(start, count, file.BlockCount()) {
		for block := segment.start; block < segment.start+segment.count; block++ {
			total += int64(file.index.BlockLength(block))
		}
	}
	return total
}

func splitmix64(value uint64) uint64 {
	value += 0x9e3779b97f4a7c15
	value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9
	value = (value ^ (value >> 27)) * 0x94d049bb133111eb
	return value ^ (value >> 31)
}

func (guard *Guard) scrubWorker() {
	defer guard.workers.Done()
	buffer := make([]byte, guard.cfg.BlockSize)
	for task := range guard.tasks {
		guard.runScrubTask(task, buffer)
		task.query.tasks.Done()
	}
}

func (guard *Guard) runScrubTask(task scrubTask, buffer []byte) {
	if err := task.query.ctx.Err(); err != nil {
		task.query.fail(err)
		return
	}
	bytes := taskBytes(task.file, task.startBlock, task.blockCount)
	if err := guard.budget.acquire(task.query.ctx, bytes); err != nil {
		task.query.fail(err)
		return
	}

	verifiedBlocks := 0
	var verifiedBytes int64
	for block := task.startBlock; block < task.startBlock+task.blockCount; block++ {
		if err := task.query.ctx.Err(); err != nil {
			task.query.fail(err)
			break
		}
		length := task.file.index.BlockLength(block)
		chunk := buffer[:length]
		count, err := task.file.data.ReadAt(chunk, int64(block)*int64(task.file.index.BlockSize))
		if err != nil && !errors.Is(err, io.EOF) {
			task.query.fail(fmt.Errorf("scrub %s block %d: %w", task.file.path, block, err))
			break
		}
		if count != length {
			task.query.fail(fmt.Errorf("scrub %s block %d: %w", task.file.path, block, io.ErrUnexpectedEOF))
			break
		}
		guard.counters.scrubChecks.Add(1)
		actual := catalog.Digest(sha256.Sum256(chunk))
		if actual != task.file.index.Digests[block] {
			guard.counters.scrubCorruptions.Add(1)
			task.query.addCorruption(Corruption{
				File:     task.file.path,
				Block:    block,
				Offset:   int64(block) * int64(task.file.index.BlockSize),
				Length:   length,
				Expected: task.file.index.Digests[block],
				Actual:   actual,
			})
		}
		verifiedBlocks++
		verifiedBytes += int64(length)
	}
	guard.counters.scrubBlocks.Add(uint64(verifiedBlocks))
	guard.counters.scrubBytes.Add(uint64(verifiedBytes))
	task.query.verified(verifiedBlocks, verifiedBytes)
}

func taskBytes(file *File, start, count int) int64 {
	var total int64
	for block := start; block < start+count; block++ {
		total += int64(file.index.BlockLength(block))
	}
	return total
}

package main

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lsafjasf/20261212/internal/wal"
)

type workloadResult struct {
	expected      map[string]struct{}
	total         int
	writeDuration time.Duration
	appendErrors  []error
}

func plannedTotal(opts scenarioOptions) int {
	writers := opts.writers
	if writers <= 0 {
		writers = 1
	}
	perWriter := opts.records / writers
	if perWriter <= 0 {
		perWriter = 1
	}
	return perWriter * writers
}

func runWriters(opts scenarioOptions, target *wal.WAL, completed *atomic.Int64) workloadResult {
	writers := opts.writers
	if writers <= 0 {
		writers = 1
	}
	perWriter := opts.records / writers
	if perWriter <= 0 {
		perWriter = 1
	}
	total := perWriter * writers
	payloadLen := opts.payloadBytes
	if payloadLen <= 0 {
		payloadLen = 1
	}

	result := workloadResult{
		expected: make(map[string]struct{}, total),
		total:    total,
	}
	if completed == nil {
		completed = &atomic.Int64{}
	}
	var expectedMu sync.Mutex
	var errorMu sync.Mutex
	var writerWG sync.WaitGroup
	started := time.Now()

	for goroutineID := 0; goroutineID < writers; goroutineID++ {
		writerWG.Add(1)
		go func(id int) {
			defer writerWG.Done()
			for i := 0; i < perWriter; i++ {
				prefix := fmt.Sprintf("w%02d-r%04d-", id, i)
				padding := payloadLen - len(prefix)
				if padding < 0 {
					padding = 0
				}
				payload := []byte(prefix + strings.Repeat("W", padding))
				key := string(payload)
				expectedMu.Lock()
				result.expected[key] = struct{}{}
				expectedMu.Unlock()
				if _, err := target.Append(payload); err != nil {
					errorMu.Lock()
					result.appendErrors = append(result.appendErrors, fmt.Errorf("writer %d record %d: %w", id, i, err))
					errorMu.Unlock()
					return
				}
				completed.Add(1)
			}
		}(goroutineID)
	}
	writerWG.Wait()
	result.writeDuration = time.Since(started)
	return result
}

func verifyPayloads(records []wal.Record, expected map[string]struct{}) int {
	seen := make(map[string]struct{}, len(records))
	mismatches := 0
	for _, record := range records {
		key := string(record.Payload)
		seen[key] = struct{}{}
		if _, ok := expected[key]; !ok {
			mismatches++
		}
	}
	for key := range expected {
		if _, ok := seen[key]; !ok {
			mismatches++
		}
	}
	return mismatches
}

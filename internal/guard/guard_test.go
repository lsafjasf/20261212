package guard

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"tierguard/internal/catalog"
)

func writeFixture(t *testing.T, dir, name string, size, blockSize int) string {
	t.Helper()
	path := filepath.Join(dir, name)
	data := make([]byte, size)
	for index := range data {
		data[index] = byte(index*31 + 7)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
	if _, err := catalog.Create(path, blockSize); err != nil {
		t.Fatalf("index fixture: %v", err)
	}
	return path
}

func testGuard(t *testing.T) *Guard {
	t.Helper()
	cfg := DefaultConfig()
	cfg.BlockSize = 4096
	cfg.MemoryLimit = 8 << 20
	cfg.CacheBytes = 1 << 20
	cfg.IOBudgetBytesPerSecond = 64 << 20
	cfg.IOBurstBytes = 128 << 10
	cfg.ScrubWorkers = 2
	cfg.ColdCoverage = 0.65
	guard, err := New(cfg)
	if err != nil {
		t.Fatalf("new guard: %v", err)
	}
	t.Cleanup(func() { guard.Close() })
	return guard
}

func corruptByte(t *testing.T, path string, offset int64) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open corruption target: %v", err)
	}
	defer file.Close()
	one := []byte{0}
	if _, err := file.ReadAt(one, offset); err != nil {
		t.Fatalf("read corruption target: %v", err)
	}
	one[0] ^= 0xff
	if _, err := file.WriteAt(one, offset); err != nil {
		t.Fatalf("write corruption target: %v", err)
	}
}

func TestReadAtDetectsCorruptionDespiteZeroBackgroundCoverage(t *testing.T) {
	const blockSize = 4096
	path := writeFixture(t, t.TempDir(), "cold.dat", blockSize*4, blockSize)
	guard := testGuard(t)
	file, err := guard.Register(path, Cold)
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := guard.SetCoverage(Cold, 0); err != nil {
		t.Fatalf("set coverage: %v", err)
	}
	corruptByte(t, path, blockSize+17)

	dst := bytes.Repeat([]byte{0xaa}, blockSize*4)
	count, err := guard.ReadAt(context.Background(), file, dst, 0)
	if !errors.Is(err, ErrCorruptBlock) {
		t.Fatalf("read error = %v, want ErrCorruptBlock", err)
	}
	if count != blockSize {
		t.Fatalf("read count = %d, want %d valid bytes before corruption", count, blockSize)
	}
	if !bytes.Equal(dst[blockSize:], bytes.Repeat([]byte{0xaa}, blockSize*3)) {
		t.Fatalf("corrupt block leaked into destination")
	}
	if stats := guard.Stats(); stats.ReadCorruptions != 1 || stats.ReadChecks != 2 {
		t.Fatalf("stats = %+v, want 2 checks and 1 corruption", stats)
	}
}

func TestScrubCoverageTrafficReduction(t *testing.T) {
	const blockSize = 4096
	path := writeFixture(t, t.TempDir(), "cold.dat", blockSize*100, blockSize)
	guard := testGuard(t)
	if _, err := guard.Register(path, Cold); err != nil {
		t.Fatalf("register: %v", err)
	}

	if err := guard.SetCoverage(Cold, 1); err != nil {
		t.Fatal(err)
	}
	baseline, err := guard.ScrubTier(context.Background(), Cold, 1)
	if err != nil {
		t.Fatalf("baseline scrub: %v", err)
	}
	if err := guard.SetCoverage(Cold, 0.65); err != nil {
		t.Fatal(err)
	}
	sampled, err := guard.ScrubTier(context.Background(), Cold, 2)
	if err != nil {
		t.Fatalf("sampled scrub: %v", err)
	}
	if baseline.SelectedBlocks != 100 || sampled.SelectedBlocks != 65 {
		t.Fatalf("selected blocks baseline=%d sampled=%d", baseline.SelectedBlocks, sampled.SelectedBlocks)
	}
	if sampled.VerifiedBytes != blockSize*65 {
		t.Fatalf("verified bytes = %d, want %d", sampled.VerifiedBytes, blockSize*65)
	}
	reduction := 1 - float64(sampled.VerifiedBytes)/float64(baseline.VerifiedBytes)
	if reduction < 0.35 {
		t.Fatalf("traffic reduction = %.4f, want >= 0.35", reduction)
	}
}

func TestAggregateCoverageUsesBatchFloor(t *testing.T) {
	const blockSize = 4096
	dir := t.TempDir()
	guard := testGuard(t)
	var files []*File
	for index := 0; index < 3; index++ {
		path := writeFixture(t, dir, fmt.Sprintf("cold-%d.dat", index), blockSize*7, blockSize)
		file, err := guard.Register(path, Cold)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, file)
	}
	if err := guard.SetCoverage(Cold, 0.65); err != nil {
		t.Fatal(err)
	}
	result, err := guard.Scrub(context.Background(), files, Cold, 3)
	if err != nil {
		t.Fatal(err)
	}
	if result.SelectedBlocks != 13 {
		t.Fatalf("selected %d blocks, want floor(21 * 0.65) = 13", result.SelectedBlocks)
	}
}

func TestCoverageUpdateAffectsNextBatch(t *testing.T) {
	const blockSize = 4096
	path := writeFixture(t, t.TempDir(), "cold.dat", blockSize*20, blockSize)
	guard := testGuard(t)
	if _, err := guard.Register(path, Cold); err != nil {
		t.Fatal(err)
	}
	if err := guard.SetCoverage(Cold, 0); err != nil {
		t.Fatal(err)
	}
	first, err := guard.ScrubTier(context.Background(), Cold, 1)
	if err != nil {
		t.Fatal(err)
	}
	if first.SelectedBlocks != 0 {
		t.Fatalf("coverage 0 selected %d blocks", first.SelectedBlocks)
	}
	if err := guard.SetCoverage(Cold, 0.5); err != nil {
		t.Fatal(err)
	}
	second, err := guard.ScrubTier(context.Background(), Cold, 2)
	if err != nil {
		t.Fatal(err)
	}
	if second.SelectedBlocks != 10 {
		t.Fatalf("coverage 0.5 selected %d blocks, want 10", second.SelectedBlocks)
	}
}

func TestMetadataLimitRejectsRegistration(t *testing.T) {
	const blockSize = 4096
	path := writeFixture(t, t.TempDir(), "large.dat", 1<<20, blockSize)
	cfg := DefaultConfig()
	cfg.BlockSize = blockSize
	cfg.MemoryLimit = 1 << 20
	cfg.ScrubWorkers = 1
	cfg.CacheBytes = cfg.MemoryLimit - int64(cfg.ScrubWorkers*blockSize)
	guard, err := New(cfg)
	if err != nil {
		t.Fatalf("new guard: %v", err)
	}
	defer guard.Close()
	if _, err := guard.Register(path, Cold); !errors.Is(err, ErrMemoryLimit) {
		t.Fatalf("register error = %v, want ErrMemoryLimit", err)
	}
}

func TestScrubReportsSelectedCorruption(t *testing.T) {
	const blockSize = 4096
	path := writeFixture(t, t.TempDir(), "cold.dat", blockSize*20, blockSize)
	guard := testGuard(t)
	file, err := guard.Register(path, Cold)
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	start := int(splitmix64(9^file.id) % uint64(file.BlockCount()))
	corruptByte(t, path, int64(start)*blockSize+3)

	if err := guard.SetCoverage(Cold, 0.65); err != nil {
		t.Fatal(err)
	}
	result, err := guard.ScrubTier(context.Background(), Cold, 9)
	if err != nil {
		t.Fatalf("scrub: %v", err)
	}
	if result.SelectedBlocks != 13 || result.VerifiedBlocks != 13 {
		t.Fatalf("result = %+v, want 13 selected and verified blocks", result)
	}
	if len(result.Corruptions) != 1 || result.Corruptions[0].Block != start {
		t.Fatalf("corruptions = %+v, want block %d", result.Corruptions, start)
	}
	if stats := guard.Stats(); stats.ScrubCorruptions != 1 {
		t.Fatalf("scrub corruptions = %d, want 1", stats.ScrubCorruptions)
	}
}

func TestConcurrentBulkQueriesShareBudget(t *testing.T) {
	const blockSize = 4096
	path := writeFixture(t, t.TempDir(), "cold.dat", 1<<20, blockSize)
	cfg := DefaultConfig()
	cfg.BlockSize = blockSize
	cfg.MemoryLimit = 8 << 20
	cfg.CacheBytes = 1 << 20
	cfg.IOBudgetBytesPerSecond = 8 << 20
	cfg.IOBurstBytes = 128 << 10
	cfg.ScrubWorkers = 4
	cfg.ColdCoverage = 1
	guard, err := New(cfg)
	if err != nil {
		t.Fatalf("new guard: %v", err)
	}
	defer guard.Close()
	if _, err := guard.Register(path, Cold); err != nil {
		t.Fatalf("register: %v", err)
	}

	const queries = 4
	started := time.Now()
	errs := make(chan error, queries)
	for query := 0; query < queries; query++ {
		go func(seed uint64) {
			_, err := guard.ScrubTier(context.Background(), Cold, seed)
			errs <- err
		}(uint64(query + 1))
	}
	for query := 0; query < queries; query++ {
		if err := <-errs; err != nil {
			t.Fatalf("scrub: %v", err)
		}
	}
	elapsed := time.Since(started)
	totalBytes := int64(queries * (1 << 20))
	lowerBound := time.Duration(float64(totalBytes-int64(cfg.IOBurstBytes)) / float64(cfg.IOBudgetBytesPerSecond) * float64(time.Second) * 0.8)
	if elapsed < lowerBound {
		t.Fatalf("elapsed %v below shared-budget lower bound %v", elapsed, lowerBound)
	}
	if stats := guard.Stats(); stats.BudgetThrottles == 0 {
		t.Fatalf("shared budget never throttled: %+v", stats)
	}
}

func TestReadAtAndScrubValidationErrors(t *testing.T) {
	path := writeFixture(t, t.TempDir(), "hot.dat", 4096, 4096)
	guard := testGuard(t)
	file, err := guard.Register(path, Hot)
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	if _, err := guard.ReadAt(context.Background(), file, make([]byte, 1), -1); err == nil {
		t.Fatal("negative offset accepted")
	}
	if _, err := guard.ReadAt(context.Background(), file, make([]byte, 1), 4096); !errors.Is(err, io.EOF) {
		t.Fatalf("past-end read error = %v, want EOF", err)
	}
	if err := guard.SetCoverage(Cold, 1.1); err == nil {
		t.Fatal("invalid coverage accepted")
	}
	if _, err := guard.Register(path, Tier(99)); err == nil {
		t.Fatal("invalid tier accepted")
	}
}

func ExampleGuard() {
	guard, _ := New(DefaultConfig())
	defer guard.Close()
	fmt.Println(guard.Coverage(Cold))
	// Output: 0.65
}

package wal

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestOrderedAcks(t *testing.T) {
	w := New(NewSimDisk(time.Millisecond), Options{MaxWait: time.Second})
	defer w.Close()

	var mu sync.Mutex
	var last uint64
	w.AckHook = func(lsn uint64) {
		mu.Lock()
		if lsn <= last {
			t.Errorf("确认顺序回退: lsn %d 在 %d 之后", lsn, last)
		}
		last = lsn
		mu.Unlock()
	}

	var wg sync.WaitGroup
	for c := 0; c < 16; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				id := fmt.Sprintf("c%d-%d", c, i)
				if err := w.AppendWait(id, []byte(id)); err != nil {
					t.Errorf("AppendWait: %v", err)
					return
				}
			}
		}(c)
	}
	wg.Wait()
	if got := w.Stats().Acked; got != 1600 {
		t.Fatalf("Acked = %d, 期望 1600", got)
	}
}

func TestDuplicateCommitPrevented(t *testing.T) {
	disk := NewSimDisk(2 * time.Millisecond)
	disk.RecordWrites(true)
	w := New(disk, Options{MaxWait: 200 * time.Millisecond})
	defer w.Close()

	f1, err := w.Append("op-1", []byte("op-1"))
	if err != nil {
		t.Fatal(err)
	}
	// 在途重复提交:应汇合到同一个 Future。
	f2, err := w.Append("op-1", []byte("op-1"))
	if err != nil {
		t.Fatal(err)
	}
	if f1 != f2 {
		t.Fatal("在途重复提交未去重")
	}
	if err := f1.Wait(); err != nil {
		t.Fatal(err)
	}
	// 已确认后的重复提交:直接返回成功,不再落盘。
	f3, err := w.Append("op-1", []byte("op-1"))
	if err != nil {
		t.Fatal(err)
	}
	if err := f3.Wait(); err != nil {
		t.Fatal(err)
	}

	count := 0
	for _, s := range disk.Written() {
		if s == "op-1" {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("op-1 落盘 %d 次,期望 1 次", count)
	}
	if w.Stats().DedupHits != 2 {
		t.Fatalf("DedupHits = %d, 期望 2", w.Stats().DedupHits)
	}
}

func TestQueueMemoryCap(t *testing.T) {
	if DefaultMaxQueueBytes != 224<<20 {
		t.Fatalf("默认队列上限 = %d, 期望 224 MiB", DefaultMaxQueueBytes)
	}
	disk := NewSimDisk(50 * time.Millisecond)
	w := New(disk, Options{
		MaxQueueBytes: 1 << 20,
		MaxWait:       30 * time.Millisecond,
		Strategy:      FailFast,
	})
	defer w.Close()

	payload := make([]byte, 64<<10)
	var rejected int
	for i := 0; i < 200; i++ {
		if _, err := w.Append(fmt.Sprintf("m%d", i), payload); err != nil {
			if !errors.Is(err, ErrWouldBlock) {
				t.Fatalf("非预期错误: %v", err)
			}
			rejected++
		}
	}
	if rejected == 0 {
		t.Fatal("队列内存上限未生效,未发生拒绝")
	}
	if got := w.Stats().MaxQueueBytes; got > 1<<20 {
		t.Fatalf("队列内存峰值 %d 超过上限 %d", got, 1<<20)
	}
}

func TestRuntimeStrategySwitch(t *testing.T) {
	disk := NewSimDisk(80 * time.Millisecond)
	w := New(disk, Options{
		MaxQueueBytes: 256 << 10,
		MaxWait:       40 * time.Millisecond,
		Strategy:      QueueWait,
	})
	defer w.Close()

	payload := make([]byte, 32<<10)
	fill := func() error {
		var err error
		for i := 0; err == nil; i++ {
			_, err = w.Append(fmt.Sprintf("s%d", i), payload)
		}
		return err
	}
	if err := fill(); !errors.Is(err, ErrTimeout) {
		t.Fatalf("QueueWait 满载应返回 ErrTimeout, 实际 %v", err)
	}

	w.SetStrategy(FailFast)
	w.SetMaxWait(5 * time.Millisecond)
	if err := fill(); !errors.Is(err, ErrWouldBlock) {
		t.Fatalf("FailFast 满载应返回 ErrWouldBlock, 实际 %v", err)
	}
	if w.Strategy() != FailFast || w.MaxWait() != 5*time.Millisecond {
		t.Fatal("运行时切换未生效")
	}
}

func TestFailFastExpiredEntriesNeverCommitted(t *testing.T) {
	disk := NewSimDisk(0)
	disk.SetProfile(0, 60*time.Millisecond, 1) // 每次刷盘都突增
	disk.RecordWrites(true)
	w := New(disk, Options{MaxWait: 30 * time.Millisecond, Strategy: FailFast})
	defer w.Close()

	var timeouts atomic.Int64
	var wg sync.WaitGroup
	for c := 0; c < 8; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				id := fmt.Sprintf("f%d-%d", c, i)
				data := append([]byte(id), make([]byte, 2048)...)
				err := w.AppendWait(id, data)
				if errors.Is(err, ErrTimeout) || errors.Is(err, ErrWouldBlock) {
					timeouts.Add(1)
					for errors.Is(err, ErrTimeout) || errors.Is(err, ErrWouldBlock) {
						time.Sleep(time.Millisecond)
						err = w.AppendWait(id, data)
					}
				}
				if err != nil {
					t.Errorf("重试后仍失败: %v", err)
					return
				}
			}
		}(c)
	}
	wg.Wait()

	seen := map[string]int{}
	for _, s := range disk.Written() {
		seen[s]++
	}
	for id, n := range seen {
		if n > 1 {
			t.Fatalf("重复提交: %s 落盘 %d 次", id, n)
		}
	}
	if len(seen) != 80 {
		t.Fatalf("落盘记录 %d 条, 期望 80", len(seen))
	}
}

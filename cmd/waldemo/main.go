// waldemo 演示 WAL 在磁盘尾延迟突增时运行时切换确认等待策略的效果。
package main

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"walruntime/wal"
)

func main() {
	disk := wal.NewSimDisk(2 * time.Millisecond)
	w := wal.New(disk, wal.Options{MaxWait: 500 * time.Millisecond, Strategy: wal.QueueWait})

	var stop atomic.Bool
	var wg sync.WaitGroup
	var mu sync.Mutex
	var lats []time.Duration
	for c := 0; c < 24; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			data := make([]byte, 4096)
			for n := 0; !stop.Load(); n++ {
				id := fmt.Sprintf("c%02d-%07d", c, n)
				copy(data, id)
				for {
					start := time.Now()
					err := w.AppendWait(id, data)
					lat := time.Since(start)
					if err == nil {
						mu.Lock()
						lats = append(lats, lat)
						mu.Unlock()
						break
					}
					time.Sleep(100 * time.Microsecond)
				}
			}
		}(c)
	}

	report := func(phase string, since time.Time, acked uint64) {
		s := w.Stats()
		rate := float64(s.Acked-acked) / time.Since(since).Seconds()
		mu.Lock()
		var p95 time.Duration
		if len(lats) > 0 {
			sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
			p95 = lats[len(lats)*95/100]
		}
		lats = lats[:0]
		mu.Unlock()
		fmt.Printf("%-28s 吞吐 %8.0f ops/s  p95 确认 %9v  队列峰值 %6d KiB  拒绝 %d 超时 %d 去重命中 %d\n",
			phase, rate, p95, s.MaxQueueBytes/1024, s.Rejected, s.Timeouts, s.DedupHits)
	}

	phase := func(name string, d time.Duration) {
		start := time.Now()
		acked := w.Stats().Acked
		time.Sleep(d)
		report(name, start, acked)
	}

	fmt.Println("阶段 1: 健康磁盘, 队列等待策略 (基线)")
	phase("基线", time.Second)

	fmt.Println("阶段 2: 注入尾延迟突增 (每 300 次刷盘一次 180ms), 保持队列等待")
	disk.SetProfile(2*time.Millisecond, 180*time.Millisecond, 300)
	phase("事故中 (队列等待)", time.Second)

	fmt.Println("阶段 3: 运行时切换为立即重试, 确认等待上限 50ms")
	w.SetStrategy(wal.FailFast)
	w.SetMaxWait(50 * time.Millisecond)
	phase("事故中 (立即重试)", 2*time.Second)

	fmt.Println("阶段 4: 磁盘恢复")
	disk.SetProfile(2*time.Millisecond, 0, 0)
	phase("恢复后", time.Second)

	stop.Store(true)
	wg.Wait()
	w.Close()
}

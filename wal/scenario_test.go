package wal

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// attempt 记录一次 AppendWait 尝试的结果。
type attempt struct {
	at  time.Time
	lat time.Duration
	ok  bool
}

// TestIncidentScenario 验收场景:磁盘尾延迟突增时在运行中把确认策略
// 从队列等待切换为立即重试,并验证:
//   - 确认顺序回退为零、重复提交为零
//   - 切换后第 95 百分位确认延迟不超过 55ms
//   - 队列内存峰值不超过 224 MiB
//   - 事故期间吞吐不低于基线的 68%
//   - 磁盘恢复后 5 秒内吞吐回升到基线的 95%
func TestIncidentScenario(t *testing.T) {
	const (
		nClients    = 24
		payloadSize = 4096
	)
	disk := NewSimDisk(2 * time.Millisecond)
	disk.RecordWrites(true)
	w := New(disk, Options{MaxWait: 500 * time.Millisecond, Strategy: QueueWait})

	var ackRegressions atomic.Int64
	var lastAckLSN atomic.Uint64
	w.AckHook = func(lsn uint64) {
		for {
			last := lastAckLSN.Load()
			if lsn <= last {
				ackRegressions.Add(1)
				return
			}
			if lastAckLSN.CompareAndSwap(last, lsn) {
				return
			}
		}
	}

	records := make([][]attempt, nClients)
	var stop atomic.Bool
	var wg sync.WaitGroup
	for c := 0; c < nClients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			data := make([]byte, payloadSize)
			for n := 0; !stop.Load(); n++ {
				id := fmt.Sprintf("c%02d-%07d", c, n)
				copy(data, id)
				for {
					start := time.Now()
					err := w.AppendWait(id, data)
					lat := time.Since(start)
					records[c] = append(records[c], attempt{at: start, lat: lat, ok: err == nil})
					if err == nil {
						break
					}
					time.Sleep(100 * time.Microsecond) // 立即重试
				}
			}
		}(c)
	}

	// 吞吐采样:每 50ms 记录一次累计确认数。
	type sample struct {
		at    time.Time
		acked uint64
	}
	var samplesMu sync.Mutex
	var samples []sample
	samplerDone := make(chan struct{})
	go func() {
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-samplerDone:
				return
			case now := <-tick.C:
				samplesMu.Lock()
				samples = append(samples, sample{at: now, acked: w.Stats().Acked})
				samplesMu.Unlock()
			}
		}
	}()

	// 阶段 1:健康基线(队列等待)。
	time.Sleep(900 * time.Millisecond)
	tBaseline := time.Now()

	// 阶段 2:磁盘尾延迟突增,运行中切换为立即重试 + 50ms 确认等待上限。
	disk.SetProfile(2*time.Millisecond, 180*time.Millisecond, 300)
	w.SetStrategy(FailFast)
	w.SetMaxWait(50 * time.Millisecond)
	tIncident := time.Now()
	time.Sleep(2 * time.Second)
	tRecover := time.Now()

	// 阶段 3:磁盘恢复。
	disk.SetProfile(2*time.Millisecond, 0, 0)
	time.Sleep(1500 * time.Millisecond)

	stop.Store(true)
	wg.Wait()
	close(samplerDone)
	w.Close()

	rateBetween := func(lo, hi time.Time) float64 {
		samplesMu.Lock()
		defer samplesMu.Unlock()
		var first, last *sample
		for i := range samples {
			s := &samples[i]
			if !s.at.Before(lo) && !s.at.After(hi) {
				if first == nil {
					first = s
				}
				last = s
			}
		}
		if first == nil || last == nil || !last.at.After(first.at) {
			return 0
		}
		return float64(last.acked-first.acked) / last.at.Sub(first.at).Seconds()
	}

	baseline := rateBetween(tBaseline.Add(-800*time.Millisecond), tBaseline)
	incident := rateBetween(tIncident.Add(100*time.Millisecond), tRecover)
	if baseline <= 0 || incident <= 0 {
		t.Fatalf("吞吐采样无效: baseline=%.0f incident=%.0f", baseline, incident)
	}
	t.Logf("基线吞吐 %.0f ops/s, 事故期间 %.0f ops/s (%.1f%%)",
		baseline, incident, 100*incident/baseline)
	if incident < 0.68*baseline {
		t.Fatalf("事故期间吞吐 %.0f 低于基线 68%% (%.0f)", incident, 0.68*baseline)
	}

	// 切换后成功确认延迟的 p95。
	var lats []time.Duration
	for c := range records {
		for _, a := range records[c] {
			if a.ok && !a.at.Before(tIncident) && a.at.Before(tRecover) {
				lats = append(lats, a.lat)
			}
		}
	}
	if len(lats) == 0 {
		t.Fatal("事故期间无成功确认样本")
	}
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	p95 := lats[len(lats)*95/100]
	t.Logf("切换后确认延迟 p95 = %v (样本 %d)", p95, len(lats))
	if p95 > 55*time.Millisecond {
		t.Fatalf("p95 确认延迟 %v 超过 55ms", p95)
	}

	if got := w.Stats().MaxQueueBytes; got > DefaultMaxQueueBytes {
		t.Fatalf("队列内存峰值 %d 超过 224 MiB", got)
	}
	t.Logf("队列内存峰值 %d 字节", w.Stats().MaxQueueBytes)

	// 恢复时间:磁盘恢复后吞吐回到基线 95% 的耗时。
	samplesMu.Lock()
	var recoveredAt time.Time
	for i := 0; i < len(samples); i++ {
		if samples[i].at.Before(tRecover) {
			continue
		}
		j := i + 4 // 200ms 窗口
		if j >= len(samples) {
			break
		}
		rate := float64(samples[j].acked-samples[i].acked) / samples[j].at.Sub(samples[i].at).Seconds()
		if rate >= 0.95*baseline {
			recoveredAt = samples[i].at
			break
		}
	}
	samplesMu.Unlock()
	if recoveredAt.IsZero() {
		t.Fatal("磁盘恢复后吞吐未回升到基线 95%")
	}
	if d := recoveredAt.Sub(tRecover); d > 5*time.Second {
		t.Fatalf("恢复耗时 %v 超过 5 秒", d)
	}
	t.Logf("吞吐恢复耗时 %v", recoveredAt.Sub(tRecover))

	if n := ackRegressions.Load(); n != 0 {
		t.Fatalf("确认顺序回退 %d 次", n)
	}
	seen := map[string]int{}
	for _, s := range disk.Written() {
		seen[s]++
	}
	dups := 0
	for _, cnt := range seen {
		if cnt > 1 {
			dups++
		}
	}
	if dups != 0 {
		t.Fatalf("重复提交 %d 条", dups)
	}
	t.Logf("落盘 %d 条, 重复 0, 确认顺序回退 0", len(seen))
}

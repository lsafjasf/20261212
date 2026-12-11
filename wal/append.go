package wal

import "time"

// Append 将一条记录放入提交队列。id 非空时作为幂等键:
// 相同 id 的重复提交(包括超时/拒绝后的重试)不会产生第二次落盘。
func (w *WAL) Append(id string, data []byte) (*Future, error) {
	if id != "" {
		if f, ok := w.lookup(id); ok {
			w.dedupHits.Add(1)
			return f, nil
		}
	}
	size := int64(len(data))
	var deadline time.Time
	if w.Strategy() == FailFast {
		if !w.canMeetDeadline(size) || !w.reserve(size) {
			w.rejected.Add(1)
			return nil, ErrWouldBlock
		}
		deadline = time.Now().Add(w.MaxWait())
	} else {
		if !w.reserveBlocking(size, w.MaxWait()) {
			w.timeouts.Add(1)
			return nil, ErrTimeout
		}
	}

	w.enqMu.Lock()
	e := &entry{id: id, data: data, size: size, deadline: deadline}
	e.fut = newFuture(w.lsn.Add(1))
	if id != "" {
		w.mu.Lock()
		if existing, ok := w.inFlight[id]; ok { // 并发下同 id 已登记
			w.mu.Unlock()
			w.enqMu.Unlock()
			w.release(size)
			w.dedupHits.Add(1)
			return existing, nil
		}
		w.inFlight[id] = e.fut
		w.mu.Unlock()
	}
	w.queue <- e // 预留保证 channel 有容量,不会阻塞
	w.enqMu.Unlock()
	return e.fut, nil
}

// AppendWait 追加并等待确认,等待时长不超过当前确认等待上限。
// 超时返回 ErrTimeout;该提交之后仍可能落盘,使用相同 id 重试即可安全汇合。
func (w *WAL) AppendWait(id string, data []byte) error {
	f, err := w.Append(id, data)
	if err != nil {
		return err
	}
	maxWait := w.MaxWait()
	if maxWait <= 0 {
		return f.Wait()
	}
	select {
	case err := <-f.done:
		return err
	case <-time.After(maxWait):
		w.timeouts.Add(1)
		return ErrTimeout
	}
}

// lookup 查询幂等键对应的在途或已确认结果。
func (w *WAL) lookup(id string) (*Future, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if f, ok := w.inFlight[id]; ok {
		return f, true
	}
	if _, ok := w.committed[id]; ok {
		f := newFuture(0)
		f.resolve(nil)
		return f, true
	}
	return nil, false
}

// canMeetDeadline 依据队列深度与刷盘速率 EMA 预估等待时间。
// 只计算排在前面 backlog 的排空时间:队列为空且刷盘空闲时新条目
// 直接进入下一批,预估等待为零,避免 EMA 低估导致准入自我封锁。
func (w *WAL) canMeetDeadline(size int64) bool {
	maxWait := int64(w.MaxWait())
	if maxWait <= 0 {
		return true
	}
	var eta int64
	if rate := w.flushRate.Load(); rate > 0 {
		eta = w.queueBytes.Load() * int64(time.Second) / rate
	}
	if w.flushBusy.Load() == 1 {
		eta += w.flushLatNs.Load()
	}
	return eta <= maxWait
}

// reserve 原子占用队列字节与条目额度。
func (w *WAL) reserve(size int64) bool {
	for {
		b := w.queueBytes.Load()
		if b+size > w.maxQueueBytes {
			return false
		}
		if w.queueBytes.CompareAndSwap(b, b+size) {
			break
		}
	}
	for {
		n := w.queueEntries.Load()
		if n+1 > w.maxQueueEntries {
			w.queueBytes.Add(-size)
			return false
		}
		if w.queueEntries.CompareAndSwap(n, n+1) {
			break
		}
	}
	for {
		m := w.maxQueueSeen.Load()
		cur := w.queueBytes.Load()
		if cur <= m || w.maxQueueSeen.CompareAndSwap(m, cur) {
			break
		}
	}
	return true
}

// reserveBlocking 在 QueueWait 策略下等待队列腾出空间,直到 maxWait。
func (w *WAL) reserveBlocking(size int64, maxWait time.Duration) bool {
	deadline := time.Now().Add(maxWait)
	for {
		if w.reserve(size) {
			return true
		}
		if maxWait <= 0 || time.Now().After(deadline) {
			return false
		}
		time.Sleep(200 * time.Microsecond)
	}
}

func (w *WAL) release(size int64) {
	w.queueBytes.Add(-size)
	w.queueEntries.Add(-1)
}

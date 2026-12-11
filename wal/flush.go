package wal

import "time"

// flushLoop 是唯一的刷盘协程:按 FIFO 组批,因此确认严格按 LSN 升序发出。
func (w *WAL) flushLoop() {
	defer w.wg.Done()
	var batch []*entry
	for {
		select {
		case e := <-w.queue:
			batch = append(batch, e)
		case <-w.closeCh:
			for {
				select {
				case e := <-w.queue:
					batch = append(batch, e)
				default:
					if len(batch) > 0 {
						w.flush(batch)
					}
					return
				}
			}
		}
		var batchBytes int64
		for _, e := range batch {
			batchBytes += e.size
		}
	drain:
		for len(batch) < maxBatchEntries && batchBytes < maxBatchBytes {
			select {
			case e := <-w.queue:
				batch = append(batch, e)
				batchBytes += e.size
			default:
				break drain
			}
		}
		w.flush(batch)
		batch = batch[:0]
	}
}

// flush 先丢弃已过确认期限的 FailFast 条目(未落盘,重试安全),
// 再将剩余条目整批写盘并按 LSN 顺序确认。
func (w *WAL) flush(batch []*entry) {
	now := time.Now()
	var datas [][]byte
	var pending []*entry
	var pendingBytes int64
	for _, e := range batch {
		if !e.deadline.IsZero() && now.After(e.deadline) {
			w.dropExpired(e)
			continue
		}
		datas = append(datas, e.data)
		pending = append(pending, e)
		pendingBytes += e.size
	}
	if len(pending) == 0 {
		return
	}

	w.flushBusy.Store(1)
	start := time.Now()
	err := w.disk.WriteSync(datas)
	dur := time.Since(start)
	w.flushBusy.Store(0)
	w.updateEMA(dur, pendingBytes)

	for _, e := range pending {
		w.release(e.size)
		if e.id != "" {
			w.markCommitted(e.id)
		}
		e.fut.resolve(err)
		if err == nil {
			w.acked.Add(1)
			if w.AckHook != nil {
				w.AckHook(e.fut.LSN)
			}
		}
	}
}

// dropExpired 丢弃未落盘的过期条目:移除幂等登记并以 ErrTimeout 结束。
func (w *WAL) dropExpired(e *entry) {
	if e.id != "" {
		w.mu.Lock()
		if cur, ok := w.inFlight[e.id]; ok && cur == e.fut {
			delete(w.inFlight, e.id)
		}
		w.mu.Unlock()
	}
	w.release(e.size)
	w.timeouts.Add(1)
	e.fut.resolve(ErrTimeout)
}

// markCommitted 将幂等键移入已确认集合(有界 FIFO 淘汰)。
func (w *WAL) markCommitted(id string) {
	w.mu.Lock()
	delete(w.inFlight, id)
	w.committed[id] = struct{}{}
	w.committedLRU = append(w.committedLRU, id)
	if len(w.committedLRU) > maxCommittedIDs {
		delete(w.committed, w.committedLRU[0])
		w.committedLRU = w.committedLRU[1:]
	}
	w.mu.Unlock()
}

// updateEMA 以 1/4 平滑系数更新刷盘延迟与吞吐的指数滑动平均。
func (w *WAL) updateEMA(dur time.Duration, bytes int64) {
	for {
		old := w.flushLatNs.Load()
		if w.flushLatNs.CompareAndSwap(old, old+(int64(dur)-old)/4) {
			break
		}
	}
	if dur > 0 {
		rate := bytes * int64(time.Second) / int64(dur)
		for {
			old := w.flushRate.Load()
			if w.flushRate.CompareAndSwap(old, old+(rate-old)/4) {
				break
			}
		}
	}
}

// Close 排空队列并停止刷盘协程。
func (w *WAL) Close() {
	w.closeOnce.Do(func() { close(w.closeCh) })
	w.wg.Wait()
}

// Stats 是 WAL 运行指标的快照。
type Stats struct {
	Acked          uint64
	Rejected       uint64
	Timeouts       uint64
	DedupHits      uint64
	QueueBytes     int64
	QueueEntries   int64
	MaxQueueBytes  int64 // 运行期间观测到的队列内存峰值
	FlushLatencyNs int64
	FlushRateBps   int64
}

// Stats 返回当前指标快照。
func (w *WAL) Stats() Stats {
	return Stats{
		Acked:          w.acked.Load(),
		Rejected:       w.rejected.Load(),
		Timeouts:       w.timeouts.Load(),
		DedupHits:      w.dedupHits.Load(),
		QueueBytes:     w.queueBytes.Load(),
		QueueEntries:   w.queueEntries.Load(),
		MaxQueueBytes:  w.maxQueueSeen.Load(),
		FlushLatencyNs: w.flushLatNs.Load(),
		FlushRateBps:   w.flushRate.Load(),
	}
}

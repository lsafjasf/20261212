package wal

import (
	"sync/atomic"
	"time"
)

// Strategy 决定调用者在磁盘尾延迟突增时的等待策略。
type Strategy int32

const (
	// QueueWait 调用者在队列中等待确认,直到超过确认等待上限。
	QueueWait Strategy = iota
	// FailFast 预估无法在确认等待上限内确认时立即拒绝,调用者马上重试。
	FailFast
)

// config 保存可在运行中原子修改的 WAL 参数。
type config struct {
	strategy atomic.Int32
	maxWait  atomic.Int64 // 纳秒
}

// Strategy 返回当前生效的等待策略。
func (w *WAL) Strategy() Strategy { return Strategy(w.cfg.strategy.Load()) }

// SetStrategy 在运行中切换等待策略,对后续 Append 立即生效。
func (w *WAL) SetStrategy(s Strategy) { w.cfg.strategy.Store(int32(s)) }

// MaxWait 返回当前确认等待上限。
func (w *WAL) MaxWait() time.Duration { return time.Duration(w.cfg.maxWait.Load()) }

// SetMaxWait 在运行中调整确认等待上限,对后续 Append 立即生效。
func (w *WAL) SetMaxWait(d time.Duration) { w.cfg.maxWait.Store(int64(d)) }

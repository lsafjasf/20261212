package wal

import (
	"sync"
	"time"
)

// SimDisk 是用于测试与演示的模拟磁盘,支持在运行中注入尾延迟突增。
type SimDisk struct {
	mu         sync.Mutex
	base       time.Duration
	spike      time.Duration
	spikeEvery int // 每第 N 次刷盘出现突增,0 表示关闭
	flushes    uint64

	record  bool
	written []string
}

// NewSimDisk 创建基础延迟为 base 的模拟磁盘。
func NewSimDisk(base time.Duration) *SimDisk {
	return &SimDisk{base: base}
}

// SetProfile 在运行中调整延迟画像,用于模拟磁盘劣化与恢复。
func (d *SimDisk) SetProfile(base, spike time.Duration, spikeEvery int) {
	d.mu.Lock()
	d.base, d.spike, d.spikeEvery = base, spike, spikeEvery
	d.mu.Unlock()
}

// RecordWrites 开启后记录每次落盘的数据内容,供重复提交检查。
func (d *SimDisk) RecordWrites(on bool) {
	d.mu.Lock()
	d.record = on
	d.mu.Unlock()
}

// WriteSync 模拟一次带 fsync 的批量写。
func (d *SimDisk) WriteSync(batch [][]byte) error {
	d.mu.Lock()
	d.flushes++
	lat := d.base
	if d.spikeEvery > 0 && d.flushes%uint64(d.spikeEvery) == 0 {
		lat += d.spike
	}
	record := d.record
	d.mu.Unlock()

	time.Sleep(lat)

	if record {
		d.mu.Lock()
		for _, b := range batch {
			d.written = append(d.written, string(b))
		}
		d.mu.Unlock()
	}
	return nil
}

// Flushes 返回累计刷盘次数。
func (d *SimDisk) Flushes() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.flushes
}

// Written 返回已记录的全部落盘数据。
func (d *SimDisk) Written() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.written...)
}

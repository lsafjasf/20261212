package wal

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrWouldBlock 表示按当前确认等待上限无法及时确认,调用者应立即重试。
	ErrWouldBlock = errors.New("wal: ack wait limit cannot be met, retry immediately")
	// ErrTimeout 表示确认等待上限已到,本次尝试未确认。
	ErrTimeout = errors.New("wal: ack wait limit exceeded")
	// ErrClosed 表示 WAL 已关闭。
	ErrClosed = errors.New("wal: closed")
)

const (
	// DefaultMaxQueueBytes 是排队数据的默认内存上限:224 MiB。
	DefaultMaxQueueBytes   int64 = 224 << 20
	DefaultMaxQueueEntries int64 = 1 << 16

	maxCommittedIDs       = 1 << 20
	maxBatchEntries       = 512
	maxBatchBytes   int64 = 1 << 20
)

// Disk 抽象底层存储,WriteSync 必须将整批数据持久化后返回。
type Disk interface {
	WriteSync(batch [][]byte) error
}

// Future 代表一次已入队提交的确认结果。
type Future struct {
	LSN  uint64
	done chan error
}

func newFuture(lsn uint64) *Future { return &Future{LSN: lsn, done: make(chan error, 1)} }

// Wait 阻塞到该提交被确认(返回 nil)或被拒绝/超时。
func (f *Future) Wait() error { return <-f.done }

func (f *Future) resolve(err error) { f.done <- err }

type entry struct {
	id       string
	data     []byte
	fut      *Future
	size     int64
	deadline time.Time // 仅 FailFast 模式使用
}

// Options 用于构造 WAL,零值字段取默认值。
type Options struct {
	MaxQueueBytes   int64
	MaxQueueEntries int64
	MaxWait         time.Duration
	Strategy        Strategy
}

// WAL 是支持组提交、幂等去重与运行时策略切换的预写日志。
type WAL struct {
	disk Disk
	cfg  config

	maxQueueBytes   int64
	maxQueueEntries int64

	queueBytes   atomic.Int64
	queueEntries atomic.Int64
	maxQueueSeen atomic.Int64
	queue        chan *entry

	enqMu        sync.Mutex // 保证 LSN 顺序与入队顺序一致
	mu           sync.Mutex
	inFlight     map[string]*Future
	committed    map[string]struct{}
	committedLRU []string

	lsn atomic.Uint64

	flushBusy  atomic.Int32
	flushLatNs atomic.Int64 // 刷盘延迟 EMA
	flushRate  atomic.Int64 // 吞吐 EMA,字节/秒

	closeCh   chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup

	// AckHook 若非空,按 LSN 升序在每次确认后回调(仅成功确认)。
	AckHook func(lsn uint64)

	acked     atomic.Uint64
	rejected  atomic.Uint64
	timeouts  atomic.Uint64
	dedupHits atomic.Uint64
}

// New 创建 WAL 并启动组提交刷盘协程。
func New(d Disk, o Options) *WAL {
	if o.MaxQueueBytes <= 0 {
		o.MaxQueueBytes = DefaultMaxQueueBytes
	}
	if o.MaxQueueEntries <= 0 {
		o.MaxQueueEntries = DefaultMaxQueueEntries
	}
	w := &WAL{
		disk:            d,
		maxQueueBytes:   o.MaxQueueBytes,
		maxQueueEntries: o.MaxQueueEntries,
		queue:           make(chan *entry, o.MaxQueueEntries),
		inFlight:        make(map[string]*Future),
		committed:       make(map[string]struct{}),
		closeCh:         make(chan struct{}),
	}
	w.cfg.strategy.Store(int32(o.Strategy))
	w.cfg.maxWait.Store(int64(o.MaxWait))
	w.wg.Add(1)
	go w.flushLoop()
	return w
}

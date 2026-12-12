package lsm

import (
	"bytes"
	"container/heap"
	"context"
	"io"
	"os"
)

type compactCall struct {
	ctx  context.Context
	done chan struct{}
	err  error
}

// Compact flushes the active memtable and folds all sorted tables into one.
// All record versions are retained, which also preserves every request ID
// needed for idempotent retries after recovery.
func (db *DB) Compact(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	db.reqMu.Lock()
	if db.closing.Load() || db.closed.Load() {
		db.reqMu.Unlock()
		return ErrClosed
	}
	call := &compactCall{ctx: ctx, done: make(chan struct{})}
	select {
	case db.compactCh <- call:
		db.reqMu.Unlock()
	case <-ctx.Done():
		db.reqMu.Unlock()
		return ctx.Err()
	}
	select {
	case <-call.done:
		return call.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (db *DB) compactLocked(ctx context.Context) error {
	if err := ctxErr(ctx); err != nil {
		return err
	}
	if err := db.flushActive(); err != nil {
		return err
	}
	db.stateMu.RLock()
	inputs := append([]*tableMeta(nil), db.tables...)
	db.stateMu.RUnlock()
	if len(inputs) < 2 {
		return nil
	}

	db.tableID++
	out, err := db.compactTables(ctx, inputs, db.tableID)
	if err != nil {
		return err
	}

	db.stateMu.Lock()
	db.tables = []*tableMeta{out}
	db.stateMu.Unlock()
	for _, tbl := range inputs {
		if err := os.Remove(tbl.Path); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	if err := syncDir(db.dir); err != nil {
		return err
	}
	db.compactions.Add(1)
	return nil
}

type mergeItem struct {
	rec record
	src int
}

type mergeHeap []mergeItem

func (h mergeHeap) Len() int { return len(h) }

func (h mergeHeap) Less(i, j int) bool {
	if c := bytes.Compare(h[i].rec.Key, h[j].rec.Key); c != 0 {
		return c < 0
	}
	return h[i].rec.Seq < h[j].rec.Seq
}

func (h mergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *mergeHeap) Push(x any) { *h = append(*h, x.(mergeItem)) }

func (h *mergeHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

func (db *DB) compactTables(ctx context.Context, inputs []*tableMeta, id uint64) (*tableMeta, error) {
	iters := make([]*tableIter, len(inputs))
	closeIters := func() {
		for _, it := range iters {
			if it != nil {
				_ = it.close()
			}
		}
	}
	defer closeIters()

	h := make(mergeHeap, 0, len(inputs))
	for i, tbl := range inputs {
		it, err := openTableIter(tbl)
		if err != nil {
			return nil, err
		}
		iters[i] = it
		r, err := it.next()
		if err == io.EOF {
			continue
		}
		if err != nil {
			return nil, err
		}
		h = append(h, mergeItem{rec: r, src: i})
	}
	heap.Init(&h)
	b, err := newTableBuilder(db.dir, id, 1)
	if err != nil {
		return nil, err
	}
	defer b.abort()

	processed := 0
	for h.Len() > 0 {
		if processed&1023 == 0 {
			if err := ctxErr(ctx); err != nil {
				return nil, err
			}
		}
		item := heap.Pop(&h).(mergeItem)
		if err := b.append(item.rec); err != nil {
			return nil, err
		}
		processed++
		next, err := iters[item.src].next()
		if err == io.EOF {
			continue
		}
		if err != nil {
			return nil, err
		}
		heap.Push(&h, mergeItem{rec: next, src: item.src})
	}
	return b.finish()
}

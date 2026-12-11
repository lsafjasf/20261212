package verify

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"lsmtakeover/internal/wal"
)

const ackMagic = "ACK1"

const ackPace = 10 * time.Millisecond

type ackBench struct {
	w       *wal.Writer
	workers int
	payload int

	mu    sync.Mutex
	seq   uint64
	acked uint64
	err   error

	reqCh     chan ackRequest
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	committer sync.WaitGroup
}

type ackRequest struct {
	writer int
	local  uint64
	done   chan error
}

type ackPoint struct {
	Acked uint64
	Seq   uint64
	At    time.Time
}

func startAckBench(dir string, workers, payload int) (*ackBench, error) {
	if payload < 1 {
		payload = 1
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	w, err := wal.OpenWriter(filepath.Join(dir, "acks.log"))
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	a := &ackBench{
		w: w, workers: workers, payload: payload, cancel: cancel,
		reqCh: make(chan ackRequest, workers*4),
	}
	a.committer.Add(1)
	go a.commitLoop(ctx)
	for i := 1; i <= workers; i++ {
		a.wg.Add(1)
		go a.writeLoop(ctx, i)
	}
	return a, nil
}

func (a *ackBench) writeLoop(ctx context.Context, writer int) {
	defer a.wg.Done()
	var local uint64
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		local++
		req := ackRequest{writer: writer, local: local, done: make(chan error, 1)}
		select {
		case a.reqCh <- req:
		case <-ctx.Done():
			return
		}
		var err error
		select {
		case err = <-req.done:
		case <-ctx.Done():
			return
		}
		if err != nil {
			a.mu.Lock()
			if a.err == nil {
				a.err = err
			}
			a.mu.Unlock()
			return
		}
		timer := time.NewTimer(ackPace)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return
		}
	}
}

func (a *ackBench) commitLoop(ctx context.Context) {
	defer a.committer.Done()
	for {
		first, ok := <-a.reqCh
		if !ok {
			return
		}
		batch := []ackRequest{first}
		timer := time.NewTimer(2 * time.Millisecond)
	collect:
		for len(batch) < 256 {
			select {
			case req, ok := <-a.reqCh:
				if !ok {
					break collect
				}
				batch = append(batch, req)
			case <-timer.C:
				break collect
			case <-ctx.Done():
				break collect
			}
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}

		a.mu.Lock()
		start, priorErr := a.seq, a.err
		a.mu.Unlock()
		if priorErr != nil {
			for _, req := range batch {
				req.done <- priorErr
			}
			continue
		}
		records := make([][]byte, len(batch))
		for i, req := range batch {
			records[i] = ackRecord(start+uint64(i)+1, req.writer, req.local, a.payload)
		}
		err := a.w.AppendBatch(records)
		if err == nil {
			a.mu.Lock()
			a.seq = start + uint64(len(batch))
			a.acked += uint64(len(batch))
			a.mu.Unlock()
		} else {
			a.mu.Lock()
			a.err = err
			a.mu.Unlock()
		}
		for _, req := range batch {
			req.done <- err
		}
	}
}

func ackRecord(seq uint64, writer int, local uint64, payload int) []byte {
	rec := make([]byte, 16+payload)
	copy(rec[0:4], ackMagic)
	binary.LittleEndian.PutUint64(rec[4:12], seq)
	binary.LittleEndian.PutUint32(rec[12:16], uint32(writer))
	for i := 0; i < payload; i++ {
		rec[16+i] = byte((local*uint64(i+7) + uint64(writer)*13) & 0xff)
	}
	return rec
}

func (a *ackBench) mark() ackPoint {
	a.mu.Lock()
	defer a.mu.Unlock()
	return ackPoint{Acked: a.acked, Seq: a.seq, At: time.Now()}
}

func (a *ackBench) stop(dir string) (uint64, uint64, uint64, error) {
	a.cancel()
	a.wg.Wait()
	close(a.reqCh)
	a.committer.Wait()
	a.mu.Lock()
	acked, lastAcked, firstErr := a.acked, a.seq, a.err
	a.mu.Unlock()
	if err := a.w.Close(); firstErr == nil {
		firstErr = err
	}
	if firstErr != nil {
		return acked, lastAcked, 0, firstErr
	}
	records, err := wal.ReadAll(filepath.Join(dir, "acks.log"))
	if err != nil {
		return acked, lastAcked, 0, err
	}
	var recovered uint64
	for _, rec := range records {
		seq, _, err := decodeAck(rec, a.payload)
		if err != nil {
			return acked, lastAcked, recovered, err
		}
		if seq != recovered+1 {
			return acked, lastAcked, recovered,
				fmt.Errorf("ack sequence gap: got %d after %d", seq, recovered)
		}
		recovered = seq
	}
	if uint64(len(records)) != acked {
		return acked, lastAcked, recovered,
			fmt.Errorf("acked=%d replayed=%d", acked, len(records))
	}
	return acked, lastAcked, recovered, nil
}

func decodeAck(rec []byte, payload int) (uint64, uint32, error) {
	if len(rec) != 16+payload || string(rec[0:4]) != ackMagic {
		return 0, 0, errors.New("verify: corrupt ack record")
	}
	return binary.LittleEndian.Uint64(rec[4:12]),
		binary.LittleEndian.Uint32(rec[12:16]), nil
}

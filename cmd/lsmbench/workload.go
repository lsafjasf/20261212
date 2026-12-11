package main

import (
	"bytes"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"lsmingest/lsm"
)

type params struct {
	Keys           int
	ValueBytes     int
	PointWrites    int
	Writers        int
	CompactKeys    int
	CompactChunks  int
	ContentionKeys int
	SyncWAL        bool
}

type generatorSource struct {
	prefix string
	count  int
	next   int
	value  []byte
}

func newGenerator(prefix string, count, valueBytes int, fill byte) *generatorSource {
	value := make([]byte, valueBytes)
	for i := range value {
		value[i] = fill
	}
	return &generatorSource{prefix: prefix, count: count, value: value}
}

func (g *generatorSource) Next() (lsm.Record, error) {
	if g.next >= g.count {
		return lsm.Record{}, io.EOF
	}
	i := g.next
	g.next++
	return lsm.Record{Key: []byte(fmt.Sprintf("%s-%012d", g.prefix, i)), Value: g.value}, nil
}

func (g *generatorSource) Close() error { return nil }

type rangeSource struct {
	prefix string
	start  int
	count  int
	next   int
	value  []byte
}

func newRangeSource(prefix string, start, count, valueBytes int) *rangeSource {
	value := make([]byte, valueBytes)
	for i := range value {
		value[i] = 'C'
	}
	return &rangeSource{prefix: prefix, start: start, count: count, value: value}
}

func (s *rangeSource) Next() (lsm.Record, error) {
	if s.next >= s.count {
		return lsm.Record{}, io.EOF
	}
	i := s.start + s.next
	s.next++
	return lsm.Record{Key: []byte(fmt.Sprintf("%s-%012d", s.prefix, i)), Value: s.value}, nil
}

func (s *rangeSource) Close() error { return nil }

type spaceSampler struct {
	db          *lsm.DB
	interval    time.Duration
	stopCh      chan struct{}
	wg          sync.WaitGroup
	peakExtra   atomic.Int64
	peakStaging atomic.Int64
}

func startSpaceSampler(db *lsm.DB, interval time.Duration) *spaceSampler {
	s := &spaceSampler{db: db, interval: interval, stopCh: make(chan struct{})}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-s.stopCh:
				return
			case <-ticker.C:
				report := db.TempSpace()
				for {
					old := s.peakExtra.Load()
					if report.ExtraBytes <= old || s.peakExtra.CompareAndSwap(old, report.ExtraBytes) {
						break
					}
				}
				for {
					old := s.peakStaging.Load()
					if report.StagingBytes <= old || s.peakStaging.CompareAndSwap(old, report.StagingBytes) {
						break
					}
				}
			}
		}
	}()
	return s
}

func (s *spaceSampler) stop() (int64, int64) {
	close(s.stopCh)
	s.wg.Wait()
	return s.peakExtra.Load(), s.peakStaging.Load()
}

type writeWorkload struct {
	barrier chan struct{}
	done    chan struct{}
	samples []time.Duration
}

func startPointWriters(db *lsm.DB, total, writers, valueBytes int) *writeWorkload {
	w := &writeWorkload{barrier: make(chan struct{}), done: make(chan struct{})}
	var wg sync.WaitGroup
	var counter atomic.Int64
	var sampleMu sync.Mutex
	w.samples = make([]time.Duration, 0, total)
	value := make([]byte, valueBytes)
	for i := range value {
		value[i] = 'P'
	}
	for worker := 0; worker < writers; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-w.barrier
			local := make([]time.Duration, 0, (total/writers)+1)
			for {
				id := counter.Add(1) - 1
				if int(id) >= total {
					break
				}
				key := []byte(fmt.Sprintf("point-%012d", id))
				start := time.Now()
				if err := db.Put(key, value); err != nil {
					panic(err)
				}
				local = append(local, time.Since(start))
			}
			sampleMu.Lock()
			w.samples = append(w.samples, local...)
			sampleMu.Unlock()
		}()
	}
	go func() {
		wg.Wait()
		close(w.done)
	}()
	return w
}

func verifyLatest(db *lsm.DB, ingestCount, pointCount, valueBytes int) verificationReport {
	report := verificationReport{ExpectedUniqueKeys: ingestCount + pointCount}
	ingestValue := bytes.Repeat([]byte{'I'}, valueBytes)
	pointValue := bytes.Repeat([]byte{'P'}, valueBytes)
	err := db.ScanLatest(func(entry lsm.Entry) error {
		report.ObservedLiveKeys++
		switch {
		case bytes.HasPrefix(entry.Key, []byte("ingest-")):
			if !bytes.Equal(entry.Value, ingestValue) {
				report.Mismatches++
			}
		case bytes.HasPrefix(entry.Key, []byte("point-")):
			if !bytes.Equal(entry.Value, pointValue) {
				report.Mismatches++
			}
		}
		return nil
	})
	if err != nil {
		panic(err)
	}
	report.Pass = report.ObservedLiveKeys == report.ExpectedUniqueKeys && report.Mismatches == 0
	return report
}

package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash"
	"hash/fnv"

	"uid4/wal/internal/wal"
)

type history struct {
	digest    hash.Hash64
	count     uint64
	nextLSN   uint64
	dataBytes uint64
}

func newHistory(nextLSN uint64) *history {
	return &history{digest: fnv.New64a(), nextLSN: nextLSN}
}

func (h *history) accept(records []wal.Record) error {
	var lsnBytes [8]byte
	for _, rec := range records {
		if rec.LSN != h.nextLSN {
			return fmt.Errorf("writer lsn %d, expected %d", rec.LSN, h.nextLSN)
		}
		binary.LittleEndian.PutUint64(lsnBytes[:], rec.LSN)
		_, _ = h.digest.Write(lsnBytes[:])
		_, _ = h.digest.Write(rec.Payload)
		h.nextLSN++
		h.count++
		h.dataBytes += uint64(len(rec.Payload))
	}
	return nil
}

func (h *history) sum64() uint64 {
	return h.digest.Sum64()
}

type batchWriter struct {
	wal     *wal.WAL
	entries []wal.Entry
	history *history
}

func newBatchWriter(w *wal.WAL, payloadBytes, batchSize int, hist *history) *batchWriter {
	entries := make([]wal.Entry, batchSize)
	for i := range entries {
		payload := bytes.Repeat([]byte{0xa5}, payloadBytes)
		entries[i].Payload = payload
	}
	return &batchWriter{wal: w, entries: entries, history: hist}
}

func (w *batchWriter) writeBatch() error {
	for i := range w.entries {
		lsn := w.history.nextLSN + uint64(i)
		binary.LittleEndian.PutUint64(w.entries[i].Payload[:8], lsn)
	}
	records, err := w.wal.AppendBatch(w.entries)
	if err != nil {
		return err
	}
	return w.history.accept(records)
}

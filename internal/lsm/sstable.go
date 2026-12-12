package lsm

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

const (
	sstMagic       = "PFXSST01"
	sstHeaderSize  = int64(len(sstMagic))
	sstRecordHdr   = 17
	sstFilePattern = "L%02d-%09d.sst"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type sstable struct {
	Path     string
	Level    int
	Entries  []Entry
	Size     int64
	Smallest []byte
	Largest  []byte
}

type sstWriter struct {
	dir         string
	level       int
	nextID      func() uint64
	target      int64
	budget      *tempBudget
	prefixAware bool
	prefixBytes int
	file        *os.File
	tmpPath     string
	finalPath   string
	count       int
	size        int64
	reserved    int64
	lastKey     []byte
	entries     []Entry
	completed   []*sstable
}

func newSSTWriter(dir string, level int, nextID func() uint64, target int64, budget *tempBudget, prefixAware bool, prefixBytes int) *sstWriter {
	return &sstWriter{
		dir:         dir,
		level:       level,
		nextID:      nextID,
		target:      target,
		budget:      budget,
		prefixAware: prefixAware,
		prefixBytes: prefixBytes,
	}
}

func (w *sstWriter) start() error {
	id := w.nextID()
	name := fmt.Sprintf(sstFilePattern, w.level, id)
	w.finalPath = filepath.Join(w.dir, name)
	w.tmpPath = w.finalPath + ".tmp"
	f, err := os.OpenFile(w.tmpPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return err
	}
	if !w.budget.reserve(sstHeaderSize) {
		f.Close()
		os.Remove(w.tmpPath)
		return fmt.Errorf("%w: cannot stage SST header", ErrTempSpace)
	}
	if _, err := io.WriteString(f, sstMagic); err != nil {
		f.Close()
		os.Remove(w.tmpPath)
		w.budget.release(sstHeaderSize)
		return err
	}
	w.file = f
	w.count = 0
	w.size = sstHeaderSize
	w.reserved = sstHeaderSize
	w.entries = w.entries[:0]
	return nil
}

func (w *sstWriter) add(entry Entry) error {
	recordSize := int64(sstRecordHdr + len(entry.Key) + len(entry.Value) + 4)
	if w.file != nil && w.count > 0 {
		atBoundary := w.prefixAware && w.size >= w.target*9/10 &&
			len(w.lastKey) > 0 && !samePrefix(w.lastKey, entry.Key, w.prefixBytes)
		if atBoundary || w.size+recordSize > w.target {
			table, err := w.finish()
			if err != nil {
				return err
			}
			if table != nil {
				w.completed = append(w.completed, table)
			}
		}
	}
	if w.file == nil {
		if sstHeaderSize+recordSize > w.budget.limit {
			return fmt.Errorf("%w: record needs %d bytes, budget is %d", ErrTempSpace, sstHeaderSize+recordSize, w.budget.limit)
		}
		if err := w.start(); err != nil {
			return err
		}
	}
	if !w.budget.reserve(recordSize) {
		if w.count == 0 {
			return fmt.Errorf("%w: record needs %d bytes, remaining budget is %d", ErrTempSpace, recordSize, w.budget.limit-w.budget.used)
		}
		table, err := w.finish()
		if err != nil {
			return err
		}
		if table != nil {
			w.completed = append(w.completed, table)
		}
		if sstHeaderSize+recordSize > w.budget.limit {
			return fmt.Errorf("%w: record needs %d bytes, budget is %d", ErrTempSpace, sstHeaderSize+recordSize, w.budget.limit)
		}
		if err := w.start(); err != nil {
			return err
		}
		if !w.budget.reserve(recordSize) {
			return fmt.Errorf("%w: cannot reserve record", ErrTempSpace)
		}
	}

	var hdr [sstRecordHdr]byte
	hdr[0] = byte(entry.Kind)
	binary.LittleEndian.PutUint32(hdr[1:5], uint32(len(entry.Key)))
	binary.LittleEndian.PutUint32(hdr[5:9], uint32(len(entry.Value)))
	binary.LittleEndian.PutUint64(hdr[9:17], entry.Seq)
	if _, err := w.file.Write(hdr[:]); err != nil {
		return w.fail(err)
	}
	if _, err := w.file.Write(entry.Key); err != nil {
		return w.fail(err)
	}
	if _, err := w.file.Write(entry.Value); err != nil {
		return w.fail(err)
	}
	crc := crc32.Update(0, crcTable, hdr[:])
	crc = crc32.Update(crc, crcTable, entry.Key)
	crc = crc32.Update(crc, crcTable, entry.Value)
	var tail [4]byte
	binary.LittleEndian.PutUint32(tail[:], crc)
	if _, err := w.file.Write(tail[:]); err != nil {
		return w.fail(err)
	}

	w.size += recordSize
	w.reserved += recordSize
	w.count++
	w.lastKey = append(w.lastKey[:0], entry.Key...)
	w.entries = append(w.entries, cloneEntry(entry))
	return nil
}

func (w *sstWriter) fail(err error) error {
	if w.file != nil {
		w.file.Close()
		os.Remove(w.tmpPath)
		w.budget.release(w.reserved)
		w.file = nil
	}
	return err
}

func (w *sstWriter) finish() (*sstable, error) {
	if w.file == nil || w.count == 0 {
		return nil, nil
	}
	if err := w.file.Close(); err != nil {
		return nil, w.fail(err)
	}
	if err := os.Rename(w.tmpPath, w.finalPath); err != nil {
		os.Remove(w.tmpPath)
		w.budget.release(w.reserved)
		w.file = nil
		return nil, err
	}
	info, err := os.Stat(w.finalPath)
	if err != nil {
		w.budget.release(w.reserved)
		w.file = nil
		return nil, err
	}
	table := &sstable{
		Path:     w.finalPath,
		Level:    w.level,
		Entries:  append([]Entry(nil), w.entries...),
		Size:     info.Size(),
		Smallest: append([]byte(nil), w.entries[0].Key...),
		Largest:  append([]byte(nil), w.entries[len(w.entries)-1].Key...),
	}
	w.budget.release(w.reserved)
	w.file = nil
	w.count = 0
	w.size = 0
	w.reserved = 0
	w.entries = w.entries[:0]
	w.lastKey = w.lastKey[:0]
	return table, nil
}

func (w *sstWriter) abort() {
	if w.file != nil {
		w.file.Close()
		os.Remove(w.tmpPath)
		w.budget.release(w.reserved)
		w.file = nil
	}
	for _, table := range w.completed {
		_ = os.Remove(table.Path)
	}
	w.completed = nil
}

func (w *sstWriter) finishAll() ([]*sstable, error) {
	last, err := w.finish()
	if err != nil {
		return nil, err
	}
	if last != nil {
		w.completed = append(w.completed, last)
	}
	out := w.completed
	w.completed = nil
	return out, nil
}

func readSST(path string, level int) (*sstable, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var magic [8]byte
	if _, err := io.ReadFull(f, magic[:]); err != nil {
		return nil, fmt.Errorf("read SST header %s: %w", path, err)
	}
	if string(magic[:]) != sstMagic {
		return nil, fmt.Errorf("bad SST magic in %s", path)
	}
	var entries []Entry
	for {
		var hdr [sstRecordHdr]byte
		if _, err := io.ReadFull(f, hdr[:]); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				break
			}
			return nil, err
		}
		kind := Kind(hdr[0])
		keyLen := binary.LittleEndian.Uint32(hdr[1:5])
		valLen := binary.LittleEndian.Uint32(hdr[5:9])
		seq := binary.LittleEndian.Uint64(hdr[9:17])
		if kind != KindPut && kind != KindDelete {
			return nil, fmt.Errorf("invalid kind %d in %s", kind, path)
		}
		if keyLen > 1<<28 || valLen > 1<<30 {
			return nil, fmt.Errorf("invalid record length in %s", path)
		}
		key := make([]byte, keyLen)
		value := make([]byte, valLen)
		if _, err := io.ReadFull(f, key); err != nil {
			return nil, fmt.Errorf("truncated key in %s: %w", path, err)
		}
		if _, err := io.ReadFull(f, value); err != nil {
			return nil, fmt.Errorf("truncated value in %s: %w", path, err)
		}
		var tail [4]byte
		if _, err := io.ReadFull(f, tail[:]); err != nil {
			return nil, fmt.Errorf("truncated checksum in %s: %w", path, err)
		}
		crc := crc32.Update(0, crcTable, hdr[:])
		crc = crc32.Update(crc, crcTable, key)
		crc = crc32.Update(crc, crcTable, value)
		if crc != binary.LittleEndian.Uint32(tail[:]) {
			return nil, fmt.Errorf("checksum mismatch in %s", path)
		}
		entries = append(entries, Entry{Key: key, Value: value, Seq: seq, Kind: kind})
	}
	if len(entries) == 0 {
		return nil, fmt.Errorf("empty SST %s", path)
	}
	for i := 1; i < len(entries); i++ {
		if bytes.Compare(entries[i-1].Key, entries[i].Key) > 0 {
			return nil, fmt.Errorf("unsorted SST %s", path)
		}
	}
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	return &sstable{
		Path:     path,
		Level:    level,
		Entries:  entries,
		Size:     info.Size(),
		Smallest: append([]byte(nil), entries[0].Key...),
		Largest:  append([]byte(nil), entries[len(entries)-1].Key...),
	}, nil
}

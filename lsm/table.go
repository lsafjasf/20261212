package lsm

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
)

const (
	tableMagic    = "LSMSST01"
	tableHeader   = 16
	tableVersion  = 1
	tableFileMode = 0o600
)

type tableMeta struct {
	Path  string
	ID    uint64
	Level int
	Count uint64
	Min   []byte
	Max   []byte
}

type tableBuilder struct {
	dir    string
	tmp    string
	final  string
	f      *os.File
	meta   tableMeta
	closed bool
}

func tablePath(dir string, id uint64) string {
	return filepath.Join(dir, fmt.Sprintf("sst-%020d.sst", id))
}

func newTableBuilder(dir string, id uint64, level int) (*tableBuilder, error) {
	b := &tableBuilder{
		dir:   dir,
		tmp:   tablePath(dir, id) + ".tmp",
		final: tablePath(dir, id),
		meta:  tableMeta{ID: id, Level: level, Path: tablePath(dir, id)},
	}
	f, err := os.OpenFile(b.tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, tableFileMode)
	if err != nil {
		return nil, err
	}
	b.f = f
	hdr := make([]byte, tableHeader)
	copy(hdr, tableMagic)
	binary.LittleEndian.PutUint32(hdr[8:12], tableVersion)
	if _, err := f.Write(hdr); err != nil {
		b.abort()
		return nil, err
	}
	return b, nil
}

func (b *tableBuilder) append(r record) error {
	if r.Seq == 0 {
		return fmt.Errorf("%w: zero sequence", ErrCorruptTable)
	}
	frame := appendFrame(nil, encodeRecord(r))
	if _, err := b.f.Write(frame); err != nil {
		return err
	}
	b.meta.Count++
	if b.meta.Min == nil || bytes.Compare(r.Key, b.meta.Min) < 0 {
		b.meta.Min = append([]byte(nil), r.Key...)
	}
	if b.meta.Max == nil || bytes.Compare(r.Key, b.meta.Max) > 0 {
		b.meta.Max = append([]byte(nil), r.Key...)
	}
	return nil
}

func (b *tableBuilder) finish() (*tableMeta, error) {
	if err := b.f.Sync(); err != nil {
		b.abort()
		return nil, err
	}
	if err := b.f.Close(); err != nil {
		b.abort()
		return nil, err
	}
	b.closed = true
	if err := os.Rename(b.tmp, b.final); err != nil {
		_ = os.Remove(b.tmp)
		return nil, err
	}
	if err := syncDir(b.dir); err != nil {
		return nil, err
	}
	return &b.meta, nil
}

func (b *tableBuilder) abort() {
	if b == nil {
		return
	}
	if !b.closed && b.f != nil {
		_ = b.f.Close()
		b.closed = true
	}
	_ = os.Remove(b.tmp)
}

func writeTable(dir string, id uint64, level int, records []record) (*tableMeta, error) {
	sort.Slice(records, func(i, j int) bool {
		if c := bytes.Compare(records[i].Key, records[j].Key); c != 0 {
			return c < 0
		}
		return records[i].Seq < records[j].Seq
	})
	b, err := newTableBuilder(dir, id, level)
	if err != nil {
		return nil, err
	}
	defer b.abort()
	for _, r := range records {
		if err := b.append(r); err != nil {
			return nil, err
		}
	}
	return b.finish()
}

func openTable(path string) (*tableMeta, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var hdr [tableHeader]byte
	if _, err := io.ReadFull(f, hdr[:]); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorruptTable, err)
	}
	if string(hdr[:8]) != tableMagic {
		return nil, fmt.Errorf("%w: bad magic", ErrCorruptTable)
	}
	if binary.LittleEndian.Uint32(hdr[8:12]) != tableVersion {
		return nil, ErrUnsupportedVersion
	}
	meta := &tableMeta{Path: path}
	if err := scanTableFile(f, func(r record) error {
		meta.Count++
		if meta.Min == nil || bytes.Compare(r.Key, meta.Min) < 0 {
			meta.Min = append([]byte(nil), r.Key...)
		}
		if meta.Max == nil || bytes.Compare(r.Key, meta.Max) > 0 {
			meta.Max = append([]byte(nil), r.Key...)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return meta, nil
}

func scanTable(tbl *tableMeta, fn func(record) error) error {
	it, err := openTableIter(tbl)
	if err != nil {
		return err
	}
	defer it.close()
	for {
		r, err := it.next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err := fn(r); err != nil {
			return err
		}
	}
}

func scanTableFile(r io.Reader, fn func(record) error) error {
	for {
		rec, err := readTableRecord(r)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err := fn(rec); err != nil {
			return err
		}
	}
}

func readTableRecord(r io.Reader) (record, error) {
	var hdr [frameHeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		if err == io.EOF {
			return record{}, io.EOF
		}
		return record{}, fmt.Errorf("%w: short frame header", ErrCorruptTable)
	}
	n := binary.LittleEndian.Uint32(hdr[0:4])
	sum := binary.LittleEndian.Uint32(hdr[4:8])
	if n == 0 || n > 160<<20 {
		return record{}, fmt.Errorf("%w: invalid frame length %d", ErrCorruptTable, n)
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		return record{}, fmt.Errorf("%w: short frame payload", ErrCorruptTable)
	}
	if err := validateFrame(payload, sum); err != nil {
		return record{}, fmt.Errorf("%w: checksum", ErrCorruptTable)
	}
	rec, err := decodeRecord(payload)
	if err != nil {
		return record{}, fmt.Errorf("%w: %v", ErrCorruptTable, err)
	}
	return rec, nil
}

type tableIter struct {
	f *os.File
}

func openTableIter(tbl *tableMeta) (*tableIter, error) {
	f, err := os.Open(tbl.Path)
	if err != nil {
		return nil, err
	}
	if _, err := f.Seek(tableHeader, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &tableIter{f: f}, nil
}

func (it *tableIter) next() (record, error) {
	return readTableRecord(it.f)
}

func (it *tableIter) close() error {
	if it == nil || it.f == nil {
		return nil
	}
	return it.f.Close()
}

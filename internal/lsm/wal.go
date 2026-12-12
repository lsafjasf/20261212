package lsm

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// walSegment is one append-only WAL generation owned by one memtable generation.
// Records use a fixed header plus CRC32C; a torn tail from a crash is ignored.
type walSegment struct {
	path       string
	file       *os.File
	syncWrites bool
}

func openWALSegment(path string, syncWrites bool) (*walSegment, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o640)
	if err != nil {
		return nil, err
	}
	return &walSegment{path: path, file: f, syncWrites: syncWrites}, nil
}

func walPath(dir string, id uint64) string {
	return filepath.Join(dir, fmt.Sprintf("wal-%09d.log", id))
}

func (w *walSegment) append(entry Entry) error {
	var hdr [walHeaderLen]byte
	copy(hdr[:4], walMagic)
	hdr[4] = byte(entry.Kind)
	binary.LittleEndian.PutUint32(hdr[5:9], uint32(len(entry.Key)))
	binary.LittleEndian.PutUint32(hdr[9:13], uint32(len(entry.Value)))
	binary.LittleEndian.PutUint64(hdr[13:21], entry.Seq)

	crc := walRecordCRC(entry.Kind, entry.Key, entry.Value, entry.Seq, hdr[4:])
	var tail [crcLen]byte
	binary.LittleEndian.PutUint32(tail[:], crc)

	if _, err := w.file.Write(hdr[:]); err != nil {
		return err
	}
	if len(entry.Key) > 0 {
		if _, err := w.file.Write(entry.Key); err != nil {
			return err
		}
	}
	if len(entry.Value) > 0 {
		if _, err := w.file.Write(entry.Value); err != nil {
			return err
		}
	}
	if _, err := w.file.Write(tail[:]); err != nil {
		return err
	}
	if w.syncWrites {
		return w.file.Sync()
	}
	return nil
}

// replayWAL reads every intact record. A short read or bad checksum at the tail
// is treated as a torn write and stops replay; a checksum failure in the middle
// is a real corruption and is returned.
func replayWAL(path string, apply func(Entry) error) error {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()

	for {
		var hdr [walHeaderLen]byte
		if _, err := io.ReadFull(f, hdr[:]); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil
			}
			return err
		}
		if string(hdr[:4]) != walMagic {
			return fmt.Errorf("wal: bad magic in %s", path)
		}
		kind := Kind(hdr[4])
		keyLen := binary.LittleEndian.Uint32(hdr[5:9])
		valLen := binary.LittleEndian.Uint32(hdr[9:13])
		seq := binary.LittleEndian.Uint64(hdr[13:21])
		if kind != KindPut && kind != KindDelete {
			return fmt.Errorf("wal: bad kind %d in %s", kind, path)
		}
		if keyLen > 1<<28 || valLen > 1<<30 {
			return fmt.Errorf("wal: impossible record length in %s", path)
		}
		key := make([]byte, keyLen)
		value := make([]byte, valLen)
		if _, err := io.ReadFull(f, key); err != nil {
			return nil // torn key
		}
		if _, err := io.ReadFull(f, value); err != nil {
			return nil // torn value
		}
		var tail [crcLen]byte
		if _, err := io.ReadFull(f, tail[:]); err != nil {
			return nil // torn checksum
		}
		want := binary.LittleEndian.Uint32(tail[:])
		if got := walRecordCRC(kind, key, value, seq, hdr[4:]); got != want {
			return fmt.Errorf("wal: checksum mismatch at seq %d in %s", seq, path)
		}
		if err := apply(Entry{Key: key, Value: value, Seq: seq, Kind: kind}); err != nil {
			return err
		}
	}
}

func (w *walSegment) syncClose() error {
	if w == nil || w.file == nil {
		return nil
	}
	err := w.file.Sync()
	if closeErr := w.file.Close(); err == nil {
		err = closeErr
	}
	w.file = nil
	return err
}

func removeWAL(path string) {
	_ = os.Remove(path)
}

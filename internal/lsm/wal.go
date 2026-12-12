package lsm

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

const (
	walMagic  = "PFLW"
	walHeader = 21
	walName   = "wal.log"
)

type writeAheadLog struct {
	file *os.File
	sync bool
}

func openWAL(dir string, syncWrites bool) (*writeAheadLog, error) {
	path := filepath.Join(dir, walName)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o640)
	if err != nil {
		return nil, err
	}
	return &writeAheadLog{file: f, sync: syncWrites}, nil
}

func (w *writeAheadLog) append(entry Entry) error {
	var hdr [walHeader]byte
	copy(hdr[:4], walMagic)
	hdr[4] = byte(entry.Kind)
	binary.LittleEndian.PutUint32(hdr[5:9], uint32(len(entry.Key)))
	binary.LittleEndian.PutUint32(hdr[9:13], uint32(len(entry.Value)))
	binary.LittleEndian.PutUint64(hdr[13:21], entry.Seq)

	var tail [4]byte
	crc := crc32.Update(0, crcTable, hdr[4:])
	crc = crc32.Update(crc, crcTable, entry.Key)
	crc = crc32.Update(crc, crcTable, entry.Value)
	binary.LittleEndian.PutUint32(tail[:], crc)

	if _, err := w.file.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := w.file.Write(entry.Key); err != nil {
		return err
	}
	if _, err := w.file.Write(entry.Value); err != nil {
		return err
	}
	if _, err := w.file.Write(tail[:]); err != nil {
		return err
	}
	if w.sync {
		return w.file.Sync()
	}
	return nil
}

func (w *writeAheadLog) replay(apply func(Entry) error) error {
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	for {
		var hdr [walHeader]byte
		if _, err := io.ReadFull(w.file, hdr[:]); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil
			}
			return err
		}
		if string(hdr[:4]) != walMagic {
			return fmt.Errorf("bad WAL magic")
		}
		kind := Kind(hdr[4])
		keyLen := binary.LittleEndian.Uint32(hdr[5:9])
		valLen := binary.LittleEndian.Uint32(hdr[9:13])
		seq := binary.LittleEndian.Uint64(hdr[13:21])
		if kind != KindPut && kind != KindDelete {
			return fmt.Errorf("bad WAL record kind %d", kind)
		}
		if keyLen > 1<<28 || valLen > 1<<30 {
			return fmt.Errorf("bad WAL record length")
		}
		key := make([]byte, keyLen)
		value := make([]byte, valLen)
		if _, err := io.ReadFull(w.file, key); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil
			}
			return err
		}
		if _, err := io.ReadFull(w.file, value); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil
			}
			return err
		}
		var tail [4]byte
		if _, err := io.ReadFull(w.file, tail[:]); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil
			}
			return err
		}
		crc := crc32.Update(0, crcTable, hdr[4:])
		crc = crc32.Update(crc, crcTable, key)
		crc = crc32.Update(crc, crcTable, value)
		if crc != binary.LittleEndian.Uint32(tail[:]) {
			return fmt.Errorf("WAL checksum mismatch at seq %d", seq)
		}
		if err := apply(Entry{Key: key, Value: value, Seq: seq, Kind: kind}); err != nil {
			return err
		}
	}
}

func (w *writeAheadLog) close() error {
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

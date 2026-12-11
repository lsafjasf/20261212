package stagedlsm

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

var checkpointMagic = [8]byte{'S', 'L', 'S', 'M', 'C', 'K', 'P', '1'}

const checkpointHeaderSize = int64(24)

type hashingReader struct {
	r io.Reader
	h hash32
	n int64
}

type hash32 interface {
	io.Writer
	Sum32() uint32
}

func (r *hashingReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if n > 0 {
		_, _ = r.h.Write(p[:n])
		r.n += int64(n)
	}
	return n, err
}

func writeCheckpoint(path string, seq uint64, data map[string][]cell, maxRecord int) error {
	tmp := path + ".tmp"
	_ = os.Remove(tmp)
	file, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		_ = file.Close()
		if !ok {
			_ = os.Remove(tmp)
		}
	}()

	hash := crc32.New(castagnoli)
	writer := bufio.NewWriterSize(io.MultiWriter(file, hash), 256<<10)
	if _, err := writer.Write(checkpointMagic[:]); err != nil {
		return err
	}
	var header [16]byte
	binary.LittleEndian.PutUint64(header[0:8], seq)
	binary.LittleEndian.PutUint64(header[8:16], uint64(len(data)))
	if _, err := writer.Write(header[:]); err != nil {
		return err
	}

	var lengthBuf [binary.MaxVarintLen64]byte
	for key, versions := range data {
		if len(versions) == 0 {
			continue
		}
		value := versions[len(versions)-1]
		payload := encodePayload(recordPayload{
			seq:       value.seq,
			key:       key,
			value:     value.value,
			tombstone: value.tombstone,
		})
		if len(payload) > maxRecord {
			return fmt.Errorf("%w: checkpoint record exceeds limit", ErrCorrupt)
		}
		n := binary.PutUvarint(lengthBuf[:], uint64(len(payload)))
		if _, err := writer.Write(lengthBuf[:n]); err != nil {
			return err
		}
		if _, err := writer.Write(payload); err != nil {
			return err
		}
	}
	if err := writer.Flush(); err != nil {
		return err
	}

	var trailer [4]byte
	binary.LittleEndian.PutUint32(trailer[:], hash.Sum32())
	if err := writeFull(file, trailer[:]); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if err := syncDir(filepath.Dir(path)); err != nil {
		return err
	}
	ok = true
	return nil
}

func readCheckpoint(path string, maxRecord int) (uint64, map[string][]cell, error) {
	data := make(map[string][]cell)
	file, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, data, nil
		}
		return 0, nil, err
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return 0, nil, err
	}
	if info.Size() < checkpointHeaderSize+4 {
		return 0, nil, fmt.Errorf("%w: checkpoint is truncated", ErrCorrupt)
	}
	payloadSize := info.Size() - 4
	hash := crc32.New(castagnoli)
	hr := &hashingReader{r: io.LimitReader(file, payloadSize), h: hash}
	reader := bufio.NewReaderSize(hr, 256<<10)

	var magic [8]byte
	if _, err := io.ReadFull(reader, magic[:]); err != nil {
		return 0, nil, fmt.Errorf("%w: checkpoint header: %v", ErrCorrupt, err)
	}
	if !bytes.Equal(magic[:], checkpointMagic[:]) {
		return 0, nil, fmt.Errorf("%w: checkpoint magic", ErrCorrupt)
	}
	var header [16]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return 0, nil, fmt.Errorf("%w: checkpoint header: %v", ErrCorrupt, err)
	}
	seq := binary.LittleEndian.Uint64(header[0:8])
	count := binary.LittleEndian.Uint64(header[8:16])

	for i := uint64(0); i < count; i++ {
		length, err := binary.ReadUvarint(reader)
		if err != nil {
			return 0, nil, fmt.Errorf("%w: checkpoint record length: %v", ErrCorrupt, err)
		}
		if length == 0 || length > uint64(maxRecord) {
			return 0, nil, fmt.Errorf("%w: checkpoint record length %d", ErrCorrupt, length)
		}
		payload := make([]byte, int(length))
		if _, err := io.ReadFull(reader, payload); err != nil {
			return 0, nil, fmt.Errorf("%w: checkpoint record: %v", ErrCorrupt, err)
		}
		rec, err := decodePayload(payload, maxRecord)
		if err != nil {
			return 0, nil, err
		}
		if rec.seq > seq {
			return 0, nil, fmt.Errorf("%w: checkpoint record seq %d > %d", ErrCorrupt, rec.seq, seq)
		}
		if _, exists := data[rec.key]; exists {
			return 0, nil, fmt.Errorf("%w: duplicate checkpoint key", ErrCorrupt)
		}
		data[rec.key] = []cell{{
			seq:       rec.seq,
			value:     rec.value,
			tombstone: rec.tombstone,
		}}
	}

	logicalBytes := hr.n - int64(reader.Buffered())
	if logicalBytes != payloadSize {
		return 0, nil, fmt.Errorf("%w: checkpoint length mismatch", ErrCorrupt)
	}
	if _, err := io.Copy(io.Discard, reader); err != nil {
		return 0, nil, err
	}
	if hr.n != payloadSize {
		return 0, nil, fmt.Errorf("%w: checkpoint checksum coverage", ErrCorrupt)
	}
	var trailer [4]byte
	if _, err := file.ReadAt(trailer[:], payloadSize); err != nil {
		return 0, nil, fmt.Errorf("%w: checkpoint checksum: %v", ErrCorrupt, err)
	}
	if binary.LittleEndian.Uint32(trailer[:]) != hash.Sum32() {
		return 0, nil, fmt.Errorf("%w: checkpoint checksum", ErrCorrupt)
	}
	return seq, data, nil
}

func syncDir(dir string) error {
	handle, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer handle.Close()
	return handle.Sync()
}

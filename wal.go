package stagedlsm

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
)

type walRecord struct {
	payload    recordPayload
	endOffset  int64
	recordSize int64
}

type walScanner struct {
	file      *os.File
	reader    *bufio.Reader
	size      int64
	offset    int64
	maxRecord int
	lastGood  int64
}

func newWALScanner(file *os.File, size int64, maxRecord int) *walScanner {
	return &walScanner{
		file:      file,
		reader:    bufio.NewReaderSize(file, 256<<10),
		size:      size,
		maxRecord: maxRecord,
	}
}

func (s *walScanner) next() (walRecord, bool, error) {
	var out walRecord
	if s.offset == s.size {
		return out, false, nil
	}
	if s.size-s.offset < 8 {
		return out, false, nil
	}

	var header [8]byte
	if _, err := io.ReadFull(s.reader, header[:]); err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return out, false, nil
		}
		return out, false, err
	}
	length := int64(binary.LittleEndian.Uint32(header[0:4]))
	wantCRC := binary.LittleEndian.Uint32(header[4:8])
	if length <= 0 || length > int64(s.maxRecord) || length > s.size-s.offset-8 {
		return out, false, nil
	}
	payload := make([]byte, int(length))
	if _, err := io.ReadFull(s.reader, payload); err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return out, false, nil
		}
		return out, false, err
	}
	if crc32.Checksum(payload, castagnoli) != wantCRC {
		return out, false, nil
	}
	rec, err := decodePayload(payload, s.maxRecord)
	if err != nil {
		return out, false, nil
	}
	s.offset += 8 + length
	s.lastGood = s.offset
	out.payload = rec
	out.endOffset = s.offset
	out.recordSize = 8 + length
	return out, true, nil
}

func writeFull(file *os.File, data []byte) error {
	for len(data) > 0 {
		n, err := file.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return fmt.Errorf("stagedlsm: short write")
		}
		data = data[n:]
	}
	return nil
}

func fileSize(file *os.File) (int64, error) {
	info, err := file.Stat()
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

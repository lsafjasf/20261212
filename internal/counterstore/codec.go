package counterstore

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

const (
	fragmentMagic      = "CNTRFRG1"
	recordMagic        = "CMRG"
	fragmentHeaderSize = 64
	recordHeaderSize   = 36

	kindRaw       uint32 = 1
	kindCompacted uint32 = 2
	defaultFlags  uint32 = 1
)

var (
	ErrCorrupt  = errors.New("counterstore: corrupt fragment")
	ErrClosed   = errors.New("counterstore: store closed")
	ErrOverflow = errors.New("counterstore: counter overflow")
)

type Record struct {
	Seq   uint64
	Key   string
	Delta int64
}

type FragmentHeader struct {
	Kind        uint32
	Flags       uint32
	ID          uint64
	CreatedNano int64
	MinSeq      uint64
	MaxSeq      uint64
	RecordCount uint64
}

func encodeRecord(record Record) []byte {
	key := []byte(record.Key)
	buf := make([]byte, recordHeaderSize+len(key))
	copy(buf[0:4], recordMagic)
	binary.LittleEndian.PutUint16(buf[4:6], 0)
	binary.LittleEndian.PutUint16(buf[6:8], recordHeaderSize)
	binary.LittleEndian.PutUint64(buf[8:16], record.Seq)
	binary.LittleEndian.PutUint64(buf[16:24], uint64(len(key)))
	binary.LittleEndian.PutUint64(buf[24:32], uint64(record.Delta))
	copy(buf[recordHeaderSize:], key)

	hash := crc32.NewIEEE()
	_, _ = hash.Write(buf[:32])
	_, _ = hash.Write(key)
	binary.LittleEndian.PutUint32(buf[32:36], hash.Sum32())
	return buf
}

func decodeRecord(data []byte, offset int) (Record, int, error) {
	if offset < 0 || offset+recordHeaderSize > len(data) {
		return Record{}, 0, fmt.Errorf("%w: short record header at %d", ErrCorrupt, offset)
	}
	if string(data[offset:offset+4]) != recordMagic {
		return Record{}, 0, fmt.Errorf("%w: bad record magic at %d", ErrCorrupt, offset)
	}
	headerLength := int(binary.LittleEndian.Uint16(data[offset+6 : offset+8]))
	if headerLength != recordHeaderSize {
		return Record{}, 0, fmt.Errorf("%w: unsupported record header length %d", ErrCorrupt, headerLength)
	}
	keyLength := int(binary.LittleEndian.Uint64(data[offset+16 : offset+24]))
	if keyLength <= 0 || keyLength > 1<<20 || offset+recordHeaderSize+keyLength > len(data) {
		return Record{}, 0, fmt.Errorf("%w: invalid key length %d at %d", ErrCorrupt, keyLength, offset)
	}
	expectedCRC := binary.LittleEndian.Uint32(data[offset+32 : offset+36])
	hash := crc32.NewIEEE()
	_, _ = hash.Write(data[offset : offset+32])
	key := data[offset+recordHeaderSize : offset+recordHeaderSize+keyLength]
	_, _ = hash.Write(key)
	if actualCRC := hash.Sum32(); actualCRC != expectedCRC {
		return Record{}, 0, fmt.Errorf("%w: record CRC mismatch at %d", ErrCorrupt, offset)
	}
	return Record{
		Seq:   binary.LittleEndian.Uint64(data[offset+8 : offset+16]),
		Key:   string(key),
		Delta: int64(binary.LittleEndian.Uint64(data[offset+24 : offset+32])),
	}, offset + recordHeaderSize + keyLength, nil
}

func encodeFragmentHeader(header FragmentHeader) [fragmentHeaderSize]byte {
	var buf [fragmentHeaderSize]byte
	copy(buf[0:8], fragmentMagic)
	binary.LittleEndian.PutUint16(buf[8:10], 1)
	binary.LittleEndian.PutUint16(buf[10:12], fragmentHeaderSize)
	binary.LittleEndian.PutUint32(buf[12:16], header.Kind)
	binary.LittleEndian.PutUint32(buf[16:20], header.Flags)
	binary.LittleEndian.PutUint64(buf[20:28], header.ID)
	binary.LittleEndian.PutUint64(buf[28:36], uint64(header.CreatedNano))
	binary.LittleEndian.PutUint64(buf[36:44], header.MinSeq)
	binary.LittleEndian.PutUint64(buf[44:52], header.MaxSeq)
	binary.LittleEndian.PutUint64(buf[52:60], header.RecordCount)
	binary.LittleEndian.PutUint32(buf[60:64], crc32.ChecksumIEEE(buf[:60]))
	return buf
}

func decodeFragmentHeader(data []byte) (FragmentHeader, error) {
	if len(data) < fragmentHeaderSize || string(data[:8]) != fragmentMagic {
		return FragmentHeader{}, fmt.Errorf("%w: bad fragment magic", ErrCorrupt)
	}
	if binary.LittleEndian.Uint16(data[8:10]) != 1 ||
		binary.LittleEndian.Uint16(data[10:12]) != fragmentHeaderSize {
		return FragmentHeader{}, fmt.Errorf("%w: unsupported fragment header", ErrCorrupt)
	}
	expectedCRC := binary.LittleEndian.Uint32(data[60:64])
	if crc32.ChecksumIEEE(data[:60]) != expectedCRC {
		return FragmentHeader{}, fmt.Errorf("%w: fragment header CRC mismatch", ErrCorrupt)
	}
	return FragmentHeader{
		Kind:        binary.LittleEndian.Uint32(data[12:16]),
		Flags:       binary.LittleEndian.Uint32(data[16:20]),
		ID:          binary.LittleEndian.Uint64(data[20:28]),
		CreatedNano: int64(binary.LittleEndian.Uint64(data[28:36])),
		MinSeq:      binary.LittleEndian.Uint64(data[36:44]),
		MaxSeq:      binary.LittleEndian.Uint64(data[44:52]),
		RecordCount: binary.LittleEndian.Uint64(data[52:60]),
	}, nil
}

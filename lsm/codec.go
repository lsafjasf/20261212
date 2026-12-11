package lsm

import (
	"encoding/binary"
	"hash/crc32"
)

const (
	recordFlagTombstone byte   = 1 << 0
	maxFramePayload     uint32 = 1 << 30
)

func appendUvarint(dst []byte, value uint64) []byte {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], value)
	return append(dst, buf[:n]...)
}

func readUvarint(buf []byte) (uint64, int, error) {
	value, n := binary.Uvarint(buf)
	if n <= 0 {
		return 0, 0, ErrInvalidSegment
	}
	return value, n, nil
}

// encodeRecordFrame encodes one versioned record as:
// u32 payloadLen | payload | u32 CRC32(payload).
func encodeRecordFrame(e Entry) ([]byte, error) {
	if len(e.Key) == 0 || len(e.Key) > 1<<24 || len(e.Value) > 1<<30 {
		return nil, ErrInvalidSegment
	}
	payload := make([]byte, 0, 16+len(e.Key)+len(e.Value))
	payload = appendUvarint(payload, e.Seq)
	var flags byte
	if e.Tombstone {
		flags |= recordFlagTombstone
	}
	payload = append(payload, flags)
	payload = appendUvarint(payload, uint64(len(e.Key)))
	payload = appendUvarint(payload, uint64(len(e.Value)))
	payload = append(payload, e.Key...)
	payload = append(payload, e.Value...)
	if uint32(len(payload)) > maxFramePayload {
		return nil, ErrInvalidSegment
	}
	frame := make([]byte, 8+len(payload))
	binary.LittleEndian.PutUint32(frame[0:4], uint32(len(payload)))
	crc := crc32.ChecksumIEEE(payload)
	binary.LittleEndian.PutUint32(frame[4+len(payload):8+len(payload)], crc)
	copy(frame[4:4+len(payload)], payload)
	return frame, nil
}

func decodeRecordPayload(payload []byte) (Entry, error) {
	var e Entry
	pos := 0
	seq, n, err := readUvarint(payload[pos:])
	if err != nil {
		return e, err
	}
	e.Seq = seq
	pos += n
	if pos >= len(payload) {
		return e, ErrInvalidSegment
	}
	flags := payload[pos]
	e.Tombstone = flags&recordFlagTombstone != 0
	pos++
	keyLen, n, err := readUvarint(payload[pos:])
	if err != nil {
		return e, err
	}
	pos += n
	valLen, n, err := readUvarint(payload[pos:])
	if err != nil {
		return e, err
	}
	pos += n
	if uint64(pos)+keyLen+valLen != uint64(len(payload)) {
		return e, ErrInvalidSegment
	}
	e.Key = append([]byte(nil), payload[pos:pos+int(keyLen)]...)
	pos += int(keyLen)
	if !e.Tombstone {
		e.Value = append([]byte(nil), payload[pos:pos+int(valLen)]...)
	}
	return e, nil
}

func encodeIndexEntry(key []byte, offset int64) []byte {
	buf := make([]byte, 0, binary.MaxVarintLen64+len(key)+binary.MaxVarintLen64)
	buf = appendUvarint(buf, uint64(len(key)))
	buf = append(buf, key...)
	buf = appendUvarint(buf, uint64(offset))
	return buf
}

func decodeIndexEntry(buf []byte) (key []byte, offset int64, next int, err error) {
	keyLen, n, err := readUvarint(buf)
	if err != nil {
		return nil, 0, 0, err
	}
	pos := n
	if uint64(pos)+keyLen > uint64(len(buf)) {
		return nil, 0, 0, ErrInvalidSegment
	}
	key = append([]byte(nil), buf[pos:pos+int(keyLen)]...)
	pos += int(keyLen)
	off, n, err := readUvarint(buf[pos:])
	if err != nil {
		return nil, 0, 0, err
	}
	offset = int64(off)
	return key, offset, pos + n, nil
}

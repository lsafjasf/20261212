package stagedlsm

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

type cell struct {
	seq       uint64
	value     []byte
	tombstone bool
}

// recordPayload is the checksummed part of a WAL frame and checkpoint entry.
type recordPayload struct {
	seq       uint64
	key       string
	value     []byte
	tombstone bool
}

func appendUvarint(dst []byte, v uint64) []byte {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], v)
	return append(dst, buf[:n]...)
}

func encodePayload(rec recordPayload) []byte {
	size := binary.MaxVarintLen64*4 + len(rec.key) + len(rec.value)
	out := make([]byte, 0, size)
	out = appendUvarint(out, rec.seq)
	if rec.tombstone {
		out = append(out, 1)
	} else {
		out = append(out, 0)
	}
	out = appendUvarint(out, uint64(len(rec.key)))
	out = appendUvarint(out, uint64(len(rec.value)))
	out = append(out, rec.key...)
	out = append(out, rec.value...)
	return out
}

func decodePayload(payload []byte, maxRecordBytes int) (recordPayload, error) {
	var rec recordPayload
	seq, n := binary.Uvarint(payload)
	if n <= 0 {
		return rec, fmt.Errorf("%w: invalid sequence", ErrCorrupt)
	}
	payload = payload[n:]
	if len(payload) < 1 {
		return rec, fmt.Errorf("%w: missing tombstone flag", ErrCorrupt)
	}
	if payload[0] > 1 {
		return rec, fmt.Errorf("%w: invalid tombstone flag", ErrCorrupt)
	}
	rec.tombstone = payload[0] == 1
	payload = payload[1:]

	keyLen, n := binary.Uvarint(payload)
	if n <= 0 {
		return rec, fmt.Errorf("%w: invalid key length", ErrCorrupt)
	}
	payload = payload[n:]
	valueLen, n := binary.Uvarint(payload)
	if n <= 0 {
		return rec, fmt.Errorf("%w: invalid value length", ErrCorrupt)
	}
	payload = payload[n:]

	if keyLen > uint64(len(payload)) || valueLen > uint64(len(payload)) {
		return rec, fmt.Errorf("%w: truncated record", ErrCorrupt)
	}
	total := keyLen + valueLen
	if total > uint64(maxRecordBytes) || total > uint64(len(payload)) {
		return rec, fmt.Errorf("%w: record exceeds limit", ErrCorrupt)
	}
	if keyLen > 0 {
		rec.key = string(payload[:keyLen])
	}
	payload = payload[keyLen:]
	if valueLen > 0 {
		rec.value = append([]byte(nil), payload[:valueLen]...)
	}
	if len(payload) != int(valueLen) {
		return rec, fmt.Errorf("%w: trailing record bytes", ErrCorrupt)
	}
	if seq == 0 {
		return rec, fmt.Errorf("%w: sequence zero", ErrCorrupt)
	}
	rec.seq = seq
	return rec, nil
}

func encodeWALFrame(rec recordPayload) []byte {
	payload := encodePayload(rec)
	frame := make([]byte, 8+len(payload))
	binary.LittleEndian.PutUint32(frame[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(frame[4:8], crc32.Checksum(payload, castagnoli))
	copy(frame[8:], payload)
	return frame
}

func recoveryCost(rec recordPayload) int64 {
	return int64(len(rec.key)+len(rec.value)) + 96
}

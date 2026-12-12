package lsm

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
)

const (
	recordVersion   = 1
	recordFlagTomb  = 1 << 0
	frameHeaderSize = 8
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type record struct {
	RequestID string
	Key       []byte
	Value     []byte
	Seq       uint64
	Tombstone bool
}

func (r record) logicalBytes() int64 {
	return int64(len(r.RequestID) + len(r.Key) + len(r.Value) + 64)
}

func fingerprint(req WriteRequest) [32]byte {
	h := sha256.New()
	var flag [1]byte
	if req.Delete {
		flag[0] = recordFlagTomb
	}
	_, _ = h.Write(flag[:])
	var size [8]byte
	binary.LittleEndian.PutUint32(size[:4], uint32(len(req.Key)))
	binary.LittleEndian.PutUint32(size[4:], uint32(len(req.Value)))
	_, _ = h.Write(size[:])
	_, _ = h.Write(req.Key)
	_, _ = h.Write(req.Value)
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func encodeRecord(r record) []byte {
	n := 1 + 1 + 8 + 2 + 4 + 4 + len(r.RequestID) + len(r.Key) + len(r.Value)
	buf := make([]byte, n)
	buf[0] = recordVersion
	if r.Tombstone {
		buf[1] = recordFlagTomb
	}
	binary.LittleEndian.PutUint64(buf[2:10], r.Seq)
	binary.LittleEndian.PutUint16(buf[10:12], uint16(len(r.RequestID)))
	binary.LittleEndian.PutUint32(buf[12:16], uint32(len(r.Key)))
	binary.LittleEndian.PutUint32(buf[16:20], uint32(len(r.Value)))
	off := 20
	off += copy(buf[off:], r.RequestID)
	off += copy(buf[off:], r.Key)
	copy(buf[off:], r.Value)
	return buf
}

func decodeRecord(payload []byte) (record, error) {
	var r record
	if len(payload) < 20 {
		return r, ErrCorruptWAL
	}
	if payload[0] != recordVersion {
		return r, ErrUnsupportedVersion
	}
	r.Seq = binary.LittleEndian.Uint64(payload[2:10])
	rl := int(binary.LittleEndian.Uint16(payload[10:12]))
	kl := int(binary.LittleEndian.Uint32(payload[12:16]))
	vl := int(binary.LittleEndian.Uint32(payload[16:20]))
	if rl < 1 || kl < 1 || vl < 0 {
		return r, ErrCorruptWAL
	}
	want := 20 + rl + kl + vl
	if want != len(payload) {
		return r, ErrCorruptWAL
	}
	r.Tombstone = payload[1]&recordFlagTomb != 0
	off := 20
	r.RequestID = string(payload[off : off+rl])
	off += rl
	r.Key = append([]byte(nil), payload[off:off+kl]...)
	off += kl
	r.Value = append([]byte(nil), payload[off:off+vl]...)
	return r, nil
}

func appendFrame(dst, payload []byte) []byte {
	var hdr [frameHeaderSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(hdr[4:8], crc32.Checksum(payload, crcTable))
	dst = append(dst, hdr[:]...)
	dst = append(dst, payload...)
	return dst
}

func validateFrame(payload []byte, sum uint32) error {
	if crc32.Checksum(payload, crcTable) != sum {
		return ErrCorruptWAL
	}
	if len(payload) < 20 {
		return ErrCorruptWAL
	}
	return nil
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

var errShortFrame = errors.New("short frame")

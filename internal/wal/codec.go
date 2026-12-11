package wal

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"time"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

type recordHeader struct {
	layout     Layout
	headerLen  int
	kind       Kind
	payloadLen int
	lsn        uint64
	txnID      uint64
	timestamp  time.Time
	payloadCRC uint32
}

func encodedSize(rec Record) (int, error) {
	if !rec.Layout.valid() {
		return 0, fmt.Errorf("wal: invalid record layout %s", rec.Layout)
	}
	if len(rec.Payload) > MaxPayloadBytes {
		return 0, fmt.Errorf("wal: payload %d exceeds limit %d", len(rec.Payload), MaxPayloadBytes)
	}
	if rec.Kind != KindData && rec.Kind != KindLayoutSwitch {
		return 0, fmt.Errorf("wal: invalid record kind %s", rec.Kind)
	}
	if rec.Layout == LayoutV1 {
		return headerV1 + len(rec.Payload), nil
	}
	return headerV2 + len(rec.Payload), nil
}

func encodeRecord(dst []byte, rec Record) (int, error) {
	n, err := encodedSize(rec)
	if err != nil {
		return 0, err
	}
	if len(dst) < n {
		return 0, fmt.Errorf("wal: encode buffer %d smaller than record %d", len(dst), n)
	}

	iler := binary.LittleEndian
	payloadCRC := crc32.Checksum(rec.Payload, castagnoli)
	if rec.Layout == LayoutV1 {
		iler.PutUint32(dst[0:4], magicV1)
		iler.PutUint32(dst[4:8], uint32(len(rec.Payload)))
		iler.PutUint64(dst[8:16], rec.LSN)
		iler.PutUint64(dst[16:24], rec.TxnID)
		dst[24] = byte(rec.Kind)
		dst[25], dst[26], dst[27] = 0, 0, 0
		iler.PutUint32(dst[28:32], crc32.Checksum(dst[0:28], castagnoli))
		iler.PutUint32(dst[32:36], payloadCRC)
		iler.PutUint32(dst[36:40], 0)
	} else {
		iler.PutUint32(dst[0:4], magicV2)
		iler.PutUint16(dst[4:6], headerV2)
		dst[6] = byte(LayoutV2)
		dst[7] = byte(rec.Kind)
		iler.PutUint32(dst[8:12], 0)
		iler.PutUint32(dst[12:16], uint32(len(rec.Payload)))
		iler.PutUint64(dst[16:24], rec.LSN)
		iler.PutUint64(dst[24:32], rec.TxnID)
		iler.PutUint64(dst[32:40], uint64(rec.Timestamp.UnixNano()))
		iler.PutUint32(dst[40:44], crc32.Checksum(dst[0:40], castagnoli))
		iler.PutUint32(dst[44:48], payloadCRC)
		iler.PutUint64(dst[48:56], 0)
	}
	copy(dst[headerLen(rec.Layout):], rec.Payload)
	return n, nil
}

func headerLen(layout Layout) int {
	if layout == LayoutV1 {
		return headerV1
	}
	return headerV2
}

func magicOf(buf []byte) (Layout, error) {
	if len(buf) < 4 {
		return LayoutAuto, ErrTruncated
	}
	switch binary.LittleEndian.Uint32(buf[:4]) {
	case magicV1:
		return LayoutV1, nil
	case magicV2:
		return LayoutV2, nil
	default:
		return LayoutAuto, fmt.Errorf("%w: unknown magic 0x%08x", ErrCorrupt, binary.LittleEndian.Uint32(buf[:4]))
	}
}

func decodeHeader(layout Layout, raw []byte) (recordHeader, error) {
	h := recordHeader{layout: layout, headerLen: headerLen(layout)}
	if len(raw) < h.headerLen {
		return h, ErrTruncated
	}
	iler := binary.LittleEndian

	if layout == LayoutV1 {
		if iler.Uint32(raw[0:4]) != magicV1 {
			return h, fmt.Errorf("%w: v1 magic mismatch", ErrCorrupt)
		}
		wantHCRC := iler.Uint32(raw[28:32])
		if got := crc32.Checksum(raw[0:28], castagnoli); got != wantHCRC {
			return h, fmt.Errorf("%w: v1 header crc %08x != %08x", ErrCorrupt, got, wantHCRC)
		}
		h.payloadLen = int(iler.Uint32(raw[4:8]))
		h.lsn = iler.Uint64(raw[8:16])
		h.txnID = iler.Uint64(raw[16:24])
		h.kind = Kind(raw[24])
		h.payloadCRC = iler.Uint32(raw[32:36])
		if reserved := iler.Uint32(raw[36:40]); reserved != 0 {
			return h, fmt.Errorf("%w: v1 reserved field %#x", ErrCorrupt, reserved)
		}
	} else {
		if iler.Uint32(raw[0:4]) != magicV2 {
			return h, fmt.Errorf("%w: v2 magic mismatch", ErrCorrupt)
		}
		if int(iler.Uint16(raw[4:6])) != headerV2 {
			return h, fmt.Errorf("%w: v2 header length %d", ErrCorrupt, iler.Uint16(raw[4:6]))
		}
		if raw[6] != byte(LayoutV2) {
			return h, fmt.Errorf("%w: v2 format byte %d", ErrCorrupt, raw[6])
		}
		if flags := iler.Uint32(raw[8:12]); flags != 0 {
			return h, fmt.Errorf("%w: unknown v2 flags %#x", ErrCorrupt, flags)
		}
		h.kind = Kind(raw[7])
		wantHCRC := iler.Uint32(raw[40:44])
		if got := crc32.Checksum(raw[0:40], castagnoli); got != wantHCRC {
			return h, fmt.Errorf("%w: v2 header crc %08x != %08x", ErrCorrupt, got, wantHCRC)
		}
		h.payloadLen = int(iler.Uint32(raw[12:16]))
		h.lsn = iler.Uint64(raw[16:24])
		h.txnID = iler.Uint64(raw[24:32])
		ts := int64(iler.Uint64(raw[32:40]))
		if ts != 0 {
			h.timestamp = time.Unix(0, ts).UTC()
		}
		h.payloadCRC = iler.Uint32(raw[44:48])
		if reserved := iler.Uint64(raw[48:56]); reserved != 0 {
			return h, fmt.Errorf("%w: v2 reserved field %#x", ErrCorrupt, reserved)
		}
	}

	if h.payloadLen < 0 || h.payloadLen > MaxPayloadBytes {
		return h, fmt.Errorf("%w: payload length %d", ErrCorrupt, h.payloadLen)
	}
	if h.kind != KindData && h.kind != KindLayoutSwitch {
		return h, fmt.Errorf("%w: unknown record kind %d", ErrCorrupt, h.kind)
	}
	return h, nil
}

func verifyPayload(h recordHeader, payload []byte) error {
	if len(payload) != h.payloadLen {
		return ErrTruncated
	}
	if got := crc32.Checksum(payload, castagnoli); got != h.payloadCRC {
		return fmt.Errorf("%w: payload crc %08x != %08x", ErrCorrupt, got, h.payloadCRC)
	}
	return nil
}

func encodeSwitchMeta(meta switchMeta) []byte {
	buf := make([]byte, 16)
	binary.LittleEndian.PutUint32(buf[0:4], uint32(meta.From))
	binary.LittleEndian.PutUint32(buf[4:8], uint32(meta.To))
	binary.LittleEndian.PutUint64(buf[8:16], meta.PrevLSN)
	return buf
}

func decodeSwitchMeta(payload []byte) (switchMeta, error) {
	var meta switchMeta
	if len(payload) != 16 {
		return meta, fmt.Errorf("%w: switch metadata length %d", ErrCorrupt, len(payload))
	}
	meta.From = Layout(binary.LittleEndian.Uint32(payload[0:4]))
	meta.To = Layout(binary.LittleEndian.Uint32(payload[4:8]))
	meta.PrevLSN = binary.LittleEndian.Uint64(payload[8:16])
	if !meta.From.valid() || !meta.To.valid() || meta.From == meta.To {
		return meta, fmt.Errorf("%w: invalid switch %s -> %s", ErrCorrupt, meta.From, meta.To)
	}
	return meta, nil
}

package wal

import (
	"bytes"
	"errors"
	"testing"
	"time"
)

func TestRecordCodecRoundTrip(t *testing.T) {
	for _, layout := range []Layout{LayoutV1, LayoutV2} {
		t.Run(layout.String(), func(t *testing.T) {
			rec := Record{
				LSN:       42,
				TxnID:     7,
				Kind:      KindData,
				Layout:    layout,
				Timestamp: time.Unix(1700000000, 123).UTC(),
				Payload:   []byte("durable payload"),
			}
			size, err := encodedSize(rec)
			if err != nil {
				t.Fatal(err)
			}
			wire := make([]byte, size)
			if _, err := encodeRecord(wire, rec); err != nil {
				t.Fatal(err)
			}
			gotLayout, err := magicOf(wire)
			if err != nil {
				t.Fatal(err)
			}
			if gotLayout != layout {
				t.Fatalf("layout = %s, want %s", gotLayout, layout)
			}
			hdr, err := decodeHeader(gotLayout, wire[:headerLen(layout)])
			if err != nil {
				t.Fatal(err)
			}
			payload := wire[headerLen(layout):]
			if err := verifyPayload(hdr, payload); err != nil {
				t.Fatal(err)
			}
			if hdr.lsn != rec.LSN || hdr.txnID != rec.TxnID || hdr.kind != KindData {
				t.Fatalf("header mismatch: %+v", hdr)
			}
			if !bytes.Equal(payload, rec.Payload) {
				t.Fatalf("payload = %q", payload)
			}
		})
	}
}

func TestRecordCodecRejectsEveryTruncation(t *testing.T) {
	for _, layout := range []Layout{LayoutV1, LayoutV2} {
		rec := Record{LSN: 1, Kind: KindData, Layout: layout, Payload: []byte("0123456789")}
		size, err := encodedSize(rec)
		if err != nil {
			t.Fatal(err)
		}
		wire := make([]byte, size)
		if _, err := encodeRecord(wire, rec); err != nil {
			t.Fatal(err)
		}
		for cut := 0; cut < len(wire); cut++ {
			gotLayout, err := magicOf(wire[:cut])
			if cut < 4 {
				if !errors.Is(err, ErrTruncated) {
					t.Fatalf("%s cut %d: err = %v", layout, cut, err)
				}
				continue
			}
			if err != nil {
				t.Fatalf("%s cut %d: magic = %v", layout, cut, err)
			}
			hsize := headerLen(gotLayout)
			if cut < hsize {
				if _, err := decodeHeader(gotLayout, wire[:cut]); !errors.Is(err, ErrTruncated) {
					t.Fatalf("%s cut %d: header err = %v", layout, cut, err)
				}
				continue
			}
			hdr, err := decodeHeader(gotLayout, wire[:hsize])
			if err != nil {
				t.Fatalf("%s cut %d: header = %v", layout, cut, err)
			}
			if err := verifyPayload(hdr, wire[hsize:cut]); !errors.Is(err, ErrTruncated) {
				t.Fatalf("%s cut %d: payload err = %v", layout, cut, err)
			}
		}
	}
}

func TestRecordCodecRejectsSingleByteDamage(t *testing.T) {
	for _, layout := range []Layout{LayoutV1, LayoutV2} {
		rec := Record{LSN: 9, Kind: KindData, Layout: layout, Payload: []byte("payload")}
		size, _ := encodedSize(rec)
		wire := make([]byte, size)
		if _, err := encodeRecord(wire, rec); err != nil {
			t.Fatal(err)
		}
		for i := range wire {
			damaged := append([]byte(nil), wire...)
			damaged[i] ^= 0x40
			gotLayout, err := magicOf(damaged)
			if err != nil {
				continue
			}
			hdr, err := decodeHeader(gotLayout, damaged[:headerLen(gotLayout)])
			if err != nil {
				continue
			}
			if err := verifyPayload(hdr, damaged[headerLen(gotLayout):]); err == nil {
				t.Fatalf("%s: byte %d damage was not detected", layout, i)
			}
		}
	}
}

func FuzzRecordCodec(f *testing.F) {
	rec := Record{LSN: 3, Kind: KindData, Layout: LayoutV2, Payload: []byte("seed")}
	wire := make([]byte, headerV2+len(rec.Payload))
	_, _ = encodeRecord(wire, rec)
	f.Add(wire)
	f.Add([]byte("WAL1"))
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, data []byte) {
		layout, err := magicOf(data)
		if err != nil {
			return
		}
		hsize := headerLen(layout)
		if len(data) < hsize {
			return
		}
		hdr, err := decodeHeader(layout, data[:hsize])
		if err != nil {
			return
		}
		if hdr.payloadLen <= len(data)-hsize {
			_ = verifyPayload(hdr, data[hsize:hsize+hdr.payloadLen])
		}
	})
}

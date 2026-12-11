package wal

import (
	"errors"
	"fmt"
)

// Layout identifies the on-disk record header format.
//
// A WAL directory may contain records in both layouts. Every record is
// self-describing, and a layout switch is represented by a control record in
// the target layout.
type Layout uint8

const (
	LayoutAuto Layout = iota
	LayoutV1
	LayoutV2
)

func (l Layout) String() string {
	switch l {
	case LayoutAuto:
		return "auto"
	case LayoutV1:
		return "v1"
	case LayoutV2:
		return "v2"
	default:
		return fmt.Sprintf("layout(%d)", l)
	}
}

func (l Layout) valid() bool {
	return l == LayoutV1 || l == LayoutV2
}

const (
	magicV1 uint32 = 0x314c4157 // "WAL1" on disk
	magicV2 uint32 = 0x324c4157 // "WAL2" on disk

	headerV1 = 40
	headerV2 = 56

	// MaxPayloadBytes bounds one record. Keeping it below 8 MiB makes a
	// single-record allocation predictable and prevents corrupt length fields
	// from causing multi-gigabyte reads.
	MaxPayloadBytes = 8 << 20
)

// Kind separates replayable application records from WAL control records.
type Kind uint8

const (
	KindData         Kind = 1
	KindLayoutSwitch Kind = 2
)

func (k Kind) String() string {
	switch k {
	case KindData:
		return "data"
	case KindLayoutSwitch:
		return "layout-switch"
	default:
		return fmt.Sprintf("kind(%d)", k)
	}
}

var (
	ErrTruncated = errors.New("wal: truncated record")
	ErrCorrupt   = errors.New("wal: corrupt record")
)

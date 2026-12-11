package engine

import "errors"

// Mode selects the active read strategy of the engine.
type Mode string

const (
	// ModeAligned only serves 4 KiB-aligned extents via the accelerated path.
	ModeAligned Mode = "aligned"
	// ModeDirect reads every extent directly, including legacy alignments.
	ModeDirect Mode = "direct"
)

// ErrUnknownMode is returned for mode values the engine does not implement.
var ErrUnknownMode = errors.New("engine: unknown read mode")

func parseMode(value Mode) (Mode, error) {
	switch value {
	case ModeAligned, ModeDirect:
		return value, nil
	default:
		return "", ErrUnknownMode
	}
}

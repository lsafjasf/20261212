package storage

import "errors"

var (
	// ErrBadLayout is returned when an extent table has gaps or overlaps.
	ErrBadLayout = errors.New("storage: invalid extent layout")
	// ErrOutOfRange is returned for reads outside the volume bounds.
	ErrOutOfRange = errors.New("storage: read range out of bounds")
)

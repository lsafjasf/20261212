package budget

import (
	"fmt"
	"math"
	"strings"
)

type Class uint8

const (
	Compact Class = iota
	Standard
	Deep
	classCount
)

const (
	CompactBytes  int64 = 3 << 10
	StandardBytes int64 = 8 << 10
	DeepBytes     int64 = 24 << 10
)

var classNames = [...]string{"compact", "standard", "deep"}

func (c Class) String() string {
	if int(c) < len(classNames) {
		return classNames[c]
	}
	return fmt.Sprintf("class(%d)", c)
}

func ParseClass(s string) (Class, error) {
	for i, name := range classNames {
		if strings.EqualFold(strings.TrimSpace(s), name) {
			return Class(i), nil
		}
	}
	return 0, fmt.Errorf("unknown stack class %q", s)
}

func (c Class) LeaseBytes() int64 {
	switch c {
	case Compact:
		return CompactBytes
	case Standard:
		return StandardBytes
	case Deep:
		return DeepBytes
	default:
		return 0
	}
}

type Priority uint8

const (
	Low Priority = iota
	Normal
	High
	priorityCount
)

func (p Priority) String() string {
	switch p {
	case Low:
		return "low"
	case Normal:
		return "normal"
	case High:
		return "high"
	default:
		return fmt.Sprintf("priority(%d)", p)
	}
}

type Shares [classCount]float64

func DefaultShares() Shares {
	return Shares{0.72, 0.20, 0.08}
}

func (s Shares) Normalize() (Shares, error) {
	var out Shares
	var sum float64
	for i, v := range s {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return out, fmt.Errorf("%s share must be finite", Class(i))
		}
		if v < 0 {
			return out, fmt.Errorf("%s share must be non-negative", Class(i))
		}
		sum += v
	}
	if sum <= 0 {
		return out, fmt.Errorf("at least one share must be positive")
	}
	for i, v := range s {
		out[i] = v / sum
	}
	return out, nil
}

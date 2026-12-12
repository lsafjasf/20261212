package lsm

import "fmt"

type tempBudget struct {
	limit int64
	basis int64
	used  int64
	peak  int64
}

func newTempBudget(activeBytes int64, ratio float64) *tempBudget {
	return newTempBudgetFloor(activeBytes, ratio, 0)
}

func newTempBudgetFloor(activeBytes int64, ratio float64, floor int64) *tempBudget {
	limit := int64(float64(activeBytes) * ratio)
	if limit < floor {
		limit = floor
	}
	if limit < 0 {
		limit = 0
	}
	return &tempBudget{limit: limit, basis: activeBytes}
}

func (b *tempBudget) reserve(n int64) bool {
	if n < 0 || b.used+n > b.limit {
		return false
	}
	b.used += n
	if b.used > b.peak {
		b.peak = b.used
	}
	return true
}

func (b *tempBudget) release(n int64) {
	b.used -= n
	if b.used < 0 {
		b.used = 0
	}
}

func (b *tempBudget) ratio() float64 {
	if b.basis <= 0 {
		return 0
	}
	return float64(b.peak) / float64(b.basis)
}

func (b *tempBudget) target(requested int64) (int64, error) {
	if requested <= 0 {
		requested = 1 << 20
	}
	if b.limit <= 0 {
		return 0, fmt.Errorf("%w: temporary-space budget is zero", ErrTempSpace)
	}
	// Leave one record of headroom for SST metadata and the next record.
	maxTarget := b.limit * 9 / 10
	if maxTarget < 1 {
		maxTarget = 1
	}
	if requested > maxTarget {
		requested = maxTarget
	}
	return requested, nil
}

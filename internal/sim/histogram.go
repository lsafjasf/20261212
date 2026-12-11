package sim

import (
	"sort"
	"time"
)

type histogram []time.Duration

func (h *histogram) add(value time.Duration) {
	*h = append(*h, value)
}

func (h histogram) percentile(p float64) time.Duration {
	if len(h) == 0 {
		return 0
	}
	values := append([]time.Duration(nil), h...)
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	index := int(float64(len(values))*p+0.999999) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(values) {
		index = len(values) - 1
	}
	return values[index]
}

func (h histogram) max() time.Duration {
	var maximum time.Duration
	for _, value := range h {
		if value > maximum {
			maximum = value
		}
	}
	return maximum
}

func millis(value time.Duration) float64 {
	return float64(value) / float64(time.Millisecond)
}

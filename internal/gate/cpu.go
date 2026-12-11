package gate

import (
	"syscall"
)

type CPUReader interface {
	Read() (float64, error)
}

type processCPUReader struct{}

func (processCPUReader) Read() (float64, error) {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return 0, err
	}
	return float64(usage.Utime.Sec) + float64(usage.Utime.Usec)/1e6 +
		float64(usage.Stime.Sec) + float64(usage.Stime.Usec)/1e6, nil
}

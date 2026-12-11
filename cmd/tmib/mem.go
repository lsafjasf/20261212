package main

import (
	"os"
	"runtime"
	"strconv"
	"strings"
)

// peakRSSMiB reports the process high-water resident set size. On Linux the
// kernel exposes VmHWM (KiB) in /proc/self/status; other platforms fall back
// to the Go runtime's current Sys allocation.
func peakRSSMiB() float64 {
	if data, err := os.ReadFile("/proc/self/status"); err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "VmHWM:") {
				fields := strings.Fields(line)
				if len(fields) >= 2 {
					if kib, err := strconv.ParseFloat(fields[1], 64); err == nil {
						return round3(kib / 1024)
					}
				}
			}
		}
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return round3(float64(ms.Sys) / (1024 * 1024))
}

package tailreplica

import (
	"bufio"
	"os"
	"strconv"
	"strings"
)

type MemoryUsage struct {
	RSSBytes     int64 `json:"rss_bytes"`
	PeakRSSBytes int64 `json:"peak_rss_bytes"`
}

func ReadMemoryUsage() MemoryUsage {
	file, err := os.Open("/proc/self/status")
	if err != nil {
		return MemoryUsage{}
	}
	defer file.Close()
	var usage MemoryUsage
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 2 {
			continue
		}
		value, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			continue
		}
		switch fields[0] {
		case "VmRSS:":
			usage.RSSBytes = value * 1024
		case "VmHWM:":
			usage.PeakRSSBytes = value * 1024
		}
	}
	return usage
}

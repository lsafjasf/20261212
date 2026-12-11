package bench

import (
	"fmt"
	"time"

	"snapshotreclaim/internal/snapstore"
)

func measureBackground(store *snapstore.Store, keys []string, opts Options, duration time.Duration) (Throughput, []string) {
	started := time.Now()
	deadline := started.Add(duration)
	var cycles int64
	var bytes int64
	var errs []string
	chunk := 8
	cursor := 0
	for time.Now().Before(deadline) {
		cycleBytes := int64(0)
		ok := true
		for i := 0; i < chunk; i++ {
			key := keys[cursor%len(keys)]
			cursor++
			value, err := store.Get(key)
			if err != nil {
				ok = false
				if len(errs) < 10 {
					errs = append(errs, fmt.Sprintf("background %s: %v", key, err))
				}
				continue
			}
			cycleBytes += int64(len(value))
		}
		if ok {
			cycles++
			bytes += cycleBytes
		}
	}
	elapsed := time.Since(started).Seconds()
	return throughputFor(elapsed, cycles, bytes), errs
}

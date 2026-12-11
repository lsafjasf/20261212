package executor

import (
	"math/rand/v2"
	"time"
)

// retryDelay returns an equal-jitter exponential backoff. The upper bound is
// capped by maxDelay, so a retry can never be deferred beyond the configured
// low-priority window (at most 20 seconds by product policy).
func retryDelay(attempt int, base, maxDelay time.Duration, random float64) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if random < 0 {
		random = 0
	}
	if random > 1 {
		random = 1
	}

	ceiling := base
	for i := 1; i < attempt && ceiling < maxDelay; i++ {
		if ceiling > maxDelay/2 {
			ceiling = maxDelay
			break
		}
		ceiling *= 2
	}
	if ceiling > maxDelay {
		ceiling = maxDelay
	}

	// Equal jitter: keep half the window deterministic and randomize the rest.
	half := ceiling / 2
	return half + time.Duration(float64(ceiling-half)*random)
}

func jitteredRetryDelay(attempt int, base, maxDelay time.Duration) time.Duration {
	return retryDelay(attempt, base, maxDelay, rand.Float64())
}

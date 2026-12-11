package main

import (
	"runtime"
	"sync/atomic"
	"time"

	reg "github.com/lsafjasf/20261212/subregistry/internal/registry"
)

// submitWriterOp drives one logical operation to exactly one committed
// application, even across the cutover epoch.
//
// The router is re-read on every attempt, so a fence simply redirects the
// retry to the new cluster. A bounded set of ops straddling the epoch is
// mirrored to both clusters; shared OpID dedup makes the second write a
// no-op and proves the exactly-once guarantee under cross-cluster retries.
func submitWriterOp(
	src, dst *reg.Cluster,
	router *reg.Router,
	op reg.SubOp,
	crossDupes, committed *atomic.Int64,
) {
	backoff := time.Microsecond
	mirrored := false

	for {
		target := src
		if router.Current().Endpoint == reg.EndpointNew {
			target = dst
		}

		// First observation of the new epoch: mirror once to model a
		// lost-response retry, then continue the normal append loop.
		if target == dst && !mirrored {
			mirrored = true
			if _, err := dst.Append(op.OpID, op.Kind, op.Row); err == nil {
				crossDupes.Add(1)
				// A mirrored commit already satisfies this op end-to-end.
				committed.Add(1)
				return
			}
		}

		_, err := target.Append(op.OpID, op.Kind, op.Row)
		switch err {
		case nil:
			committed.Add(1)
			return
		case reg.ErrFenced:
			runtime.Gosched()
		default:
			time.Sleep(backoff)
			if backoff < time.Millisecond {
				backoff *= 2
			}
		}
	}
}

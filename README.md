# 20261212

Repository initialized for 20261212.

## Shared Resource Registry (`registry/`)

A shared resource registration service with a runtime-switchable
release-confirmation mode, so terminating and paused task groups each
complete their resource handover independently.

- `Registry.SwapRule` atomically replaces the release-confirmation rule
  (`ImmediateRule`, `DeferredRule`, `AckRule`, `ClassRule`) while handovers
  are in flight; in-flight handovers finish under the rule they started with.
- Two-phase handover (`Leased -> Handover -> Released -> Idle`) uses
  compare-and-swap transitions so releases happen exactly once; duplicate
  attempts are rejected idempotently.
- Open buffers are never reclaimed: completion waits for all open handles
  to drain before the resource returns to the pool.
- `Metrics` tracks early returns, duplicate releases, handover convergence,
  background deferral, and healthy-tenant operation latency.

### Verification

`go test ./... -race` runs the invariant unit tests plus a stress test that
interleaves 2000 terminating/pausing task groups (with a mid-run rule swap)
and asserts: zero early returns, zero duplicate releases, handover
convergence within 4s, healthy-tenant p99 latency <= 150ms, and background
group deferral <= 6s.

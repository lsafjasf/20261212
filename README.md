# 20261212

Repository initialized for 20261212.

## Batch output pipeline with runtime backpressure reallocation

`internal/pipe` routes batch results to per-receiver sinks and reallocates
the shared in-memory quota across sinks at runtime, so one slow receiver
cannot occupy the whole result channel.

Design:

- `Router` assigns every result a per-receiver sequence number and hands it
  to the receiver's `Sink`.
- Each `Sink` has a single writer goroutine (ordering + exactly-once), a
  bounded in-memory queue sized by its current quota, and an on-disk
  `Spill` for overflow. Paused sinks spill everything to disk.
- A global `Budget` caps total buffer memory (default 384 MB); quotas are
  reallocated every interval by the rebalancer: paused sinks are pinned to
  the floor, others share the pool proportional to drain rate and backlog.

Verified guarantees (see `cmd/sim`):

- zero duplicate writes and zero cross-receiver interleaving
- 100% successful-result completeness
- p99 <= 140 ms on unaffected channels while a slow receiver backs up
- low-tier receiver can be paused 45 s (results spill to disk, then drain)
- peak buffer memory never exceeds the 384 MB budget

Run the verification simulator (about 65 s, includes the 45 s pause):

```sh
go run ./cmd/sim                 # default 384 MB budget
go run ./cmd/sim -mem 16777216   # tight-memory scenario
go test -race ./internal/pipe/   # unit invariants
```

#!/usr/bin/env bash
# Full acceptance gate: unit/integration/race tests plus requirement bench.
set -euo pipefail

cd "$(dirname "$0")/.."

echo "== go vet =="
go vet ./...

echo "== unit + integration tests (race detector) =="
go test -race -timeout 180s ./...

echo "== acceptance bench (p99 / throughput / deferral / RSS) =="
go run ./cmd/bench

echo
echo "All acceptance checks passed."

#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

gofmt -w cmd internal
go vet ./...
go test -count=1 ./...
go test -race -count=1 ./...
go run ./cmd/counterbench --strict --json artifacts/benchmark.json

#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

gofmt -w ./lsm ./cmd
go vet ./...
go test -count=1 ./...
go test -race -count=1 ./...
mkdir -p ./artifacts
go run ./cmd/lsmdemo -mode verify -dir ./tmp/bench-final \
  > ./artifacts/verification.json

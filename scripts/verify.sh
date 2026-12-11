#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"
mkdir -p artifacts bin

go test ./...
go test -race ./internal/...
go vet ./...
go build -trimpath -o bin/tierguard ./cmd/tierguard

./bin/tierguard bench -json artifacts/bench.json | tee artifacts/bench.txt

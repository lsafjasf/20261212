#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

echo "== gofmt =="
gofmt -w lsm cmd

echo "== unit tests =="
go test ./... -count=1

echo "== race detector =="
go test -race ./lsm -count=1

echo "== vet =="
go vet ./...

echo "== default benchmark =="
go run ./cmd/lsmbench -json artifacts/bench.json

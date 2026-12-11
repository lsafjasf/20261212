#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

mkdir -p artifacts bin

go test -race ./... -count=1
go vet ./...
go build -o bin/layerhandover ./cmd/layerhandover

./bin/layerhandover bench \
  -layers 100000 \
  -layer-size 4096 \
  -workers 4 \
  -pull-workers 8 \
  -baseline 2s \
  -post 1s \
  -json artifacts/benchmark.json \
  > /dev/null

echo "all checks passed; result: artifacts/benchmark.json"

#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

go test -race -count=1 ./...
go run ./cmd/walbench \
  -baseline 1s \
  -migration 1s \
  -recovery-mb 64

#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
gofmt -w wal cmd
go test ./... -count=1
go vet ./...
go run ./cmd/walcheck -json artifacts/acceptance.json

#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

echo "[1/5] gofmt"
files="$(gofmt -l $(find . -name '*.go' -type f))"
if [[ -n "$files" ]]; then
  echo "gofmt required:"
  echo "$files"
  exit 1
fi

echo "[2/5] go vet"
go vet ./...

echo "[3/5] go test"
go test ./... -count=1

echo "[4/5] go test -race"
go test -race ./... -count=1

echo "[5/5] 1000-snapshot acceptance"
go run ./cmd/snapreclaim -json artifacts/verification.json | tee artifacts/verification.log

echo "verify: all checks passed"

#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

echo "== gofmt =="
unformatted="$(gofmt -l cmd internal)"
if [[ -n "${unformatted}" ]]; then
  echo "unformatted files:"
  echo "${unformatted}"
  exit 1
fi

echo "== go vet =="
go vet ./...

echo "== unit tests =="
go test ./... -count=1

echo "== race tests =="
go test -race ./internal/quota -count=1

echo "== acceptance benchmark =="
go run ./cmd/quota-bench -output artifacts/quota-report.json

echo "All verification checks passed."

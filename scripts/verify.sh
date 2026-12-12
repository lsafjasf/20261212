#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
mkdir -p artifacts

# The platform may run this from a non-login shell; ensure the user Go toolchain
# installed under ~/.local/bin is discoverable.
export PATH="$HOME/.local/bin:/usr/local/go/bin:$PATH"

echo "[1/6] gofmt"
files="$(gofmt -l $(find . -name '*.go' -type f -not -path './.gocache/*'))"
if [[ -n "$files" ]]; then
	echo "gofmt required:"
	echo "$files"
	exit 1
fi

echo "[2/6] go vet"
go vet ./...

echo "[3/6] unit and semantic tests"
go test ./... -count=1

echo "[4/6] race detector"
go test -race ./... -count=1

echo "[5/6] consistent backup acceptance (default scale)"
go run ./cmd/backupbench -json artifacts/verification.json 2>&1 | tee artifacts/verification.log

echo "[6/6] report gate summary"
python3 - <<'PY'
import json, sys
with open("artifacts/verification.json", encoding="utf-8") as f:
    report = json.load(f)
for name, ok in report["gates"].items():
    print(f"[{'PASS' if ok else 'FAIL'}] {name}")
if not report.get("pass"):
    sys.exit("acceptance report did not pass all gates")
print("verify: all checks passed")
PY

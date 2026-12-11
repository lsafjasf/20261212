#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

echo "== go test (race) =="
go test -race ./...

echo "== build =="
go build -o bin/tmib ./cmd/tmib

echo "== validate sample =="
./bin/tmib validate --in artifacts/sample.tmib --out artifacts/cli-validate.json

echo "== accuracy suite =="
./bin/tmib accuracy --out artifacts/accuracy-report.json

echo "== benchmark gates (256 MiB, 67,108,864 elements) =="
./bin/tmib bench --elements 67108864 --width 4 --repeats 7 --out artifacts/benchmark.json

echo "== corruption must fail with non-zero exit =="
python3 - <<'PY'
import pathlib, struct, subprocess, sys, tempfile

root = pathlib.Path("artifacts/sample.tmib")
buf = bytearray(root.read_bytes())
# Flip an in-range index (element 1) into an out-of-range boundary violation.
struct.pack_into("<I", buf, 32 + 4, 9999)
with tempfile.NamedTemporaryFile(suffix=".tmib", delete=False) as f:
    f.write(buf)
    bad = f.name

proc = subprocess.run(
    ["./bin/tmib", "validate", "--in", bad, "--points"],
    capture_output=True, text=True,
)
if proc.returncode == 0:
    sys.exit("corrupt buffer was accepted")
report = proc.stdout
if '"bad_index"' not in report or '"element":1' not in report:
    sys.exit(f"bad index not localized: {report}")
print("corruption rejected and localized:", report.strip())
PY

echo "all gates passed"

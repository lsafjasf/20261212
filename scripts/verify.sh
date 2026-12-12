#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

mkdir -p artifacts

echo "== format =="
cargo fmt --all -- --check

echo "== clippy =="
cargo clippy --all-targets -- -D warnings

echo "== tests =="
cargo test --all-targets

echo "== release build =="
cargo build --release
TUCL="./target/release/tucl"

echo "== generated round-trip fixture =="
"$TUCL" gen --out artifacts/generated-sample.tuc --records 20000
"$TUCL" verify --in artifacts/generated-sample.tuc --json > artifacts/generated-verify.json
"$TUCL" restore --in artifacts/generated-sample.tuc --out artifacts/restored.jsonl
python3 - <<'PY'
import json
from pathlib import Path

report = json.loads(Path("artifacts/generated-verify.json").read_text())
assert report["ok"] is True
assert report["declared"] == 20000
assert report["accepted"] == 20000
assert report["rejected"] == 0
lines = Path("artifacts/restored.jsonl").read_text().splitlines()
assert len(lines) == 20000
PY

echo "== accuracy metrics =="
"$TUCL" accuracy --out artifacts/accuracy.json
python3 - <<'PY'
import json
from pathlib import Path

report = json.loads(Path("artifacts/accuracy.json").read_text())
assert report["pass"] is True
assert report["legal_object_restore_rate"] == 1.0
assert report["bad_payload_results"] == 0
assert report["error_localization_accuracy"] == 1.0
assert report["records_checked"] == 4101
assert {case["code"] for case in report["errors_classified"]} == {
    "unknown_tag",
    "missing_payload",
    "recursive_alias",
}
PY

echo "== throughput and memory benchmark =="
"$TUCL" bench --records 1000000 --repeats 5 --out artifacts/benchmark.json
python3 - <<'PY'
import json
from pathlib import Path

report = json.loads(Path("artifacts/benchmark.json").read_text())
assert report["accepted"] == 1_000_000
assert report["rejected"] == 0
assert report["throughput_drop_percent"] <= 15.0
assert report["peak_rss_mib"] <= 128.0
PY

if [[ -f artifacts/sample.tuc ]]; then
  echo "== provided legal sample =="
  set +e
  "$TUCL" verify --in artifacts/sample.tuc --json > artifacts/sample-verify.json
  sample_status=$?
  set -e
  test "$sample_status" -eq 0
  python3 - <<'PY'
import json
from pathlib import Path

report = json.loads(Path("artifacts/sample-verify.json").read_text())
assert report["ok"] is True
assert report["accepted"] == 20000
assert report["rejected"] == 0
PY
fi

if [[ -f artifacts/corrupt.tuc ]]; then
  echo "== provided corrupt corpus =="
  set +e
  "$TUCL" verify --in artifacts/corrupt.tuc --json > artifacts/verify.json
  corrupt_status=$?
  set -e
  test "$corrupt_status" -eq 2
  python3 - <<'PY'
import json
from collections import Counter
from pathlib import Path

report = json.loads(Path("artifacts/verify.json").read_text())
assert report["ok"] is False
assert report["records_seen"] == 20000
assert report["accepted"] == 19844
assert report["rejected"] == 156
counts = Counter(error["code"] for error in report["errors"])
assert counts == {"unknown_tag": 78, "missing_payload": 78}, counts
first = report["errors"][0]
assert (first["code"], first["offset"], first["record_offset"], first["record_index"]) == (
    "unknown_tag", 1078, 1066, 42
)
assert first["path"] == "$.tag"
PY
fi

echo "verify.sh passed"

#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

echo "== syntax check =="
python3 -m compileall -q workflow_migration benchmark_migration.py tests

echo "== unit tests =="
python3 -m unittest discover -s tests -v

echo "== 50k migration benchmark =="
python3 benchmark_migration.py --runs 50000 --json artifacts/benchmark.json

echo "all checks passed"

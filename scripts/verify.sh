#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

python3 -m compileall -q memory_negotiation benchmark_memory_negotiation.py
python3 -m unittest discover -s tests -v
python3 benchmark_memory_negotiation.py \
  --requests "${BENCH_REQUESTS:-100000}" \
  --output artifacts/memory-negotiation-benchmark.json

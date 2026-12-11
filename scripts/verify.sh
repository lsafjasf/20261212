#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
mkdir -p artifacts

LOG_PATH="artifacts/verification-run.log"
{
  echo "=== tombstone-tier verification @ $(date -u +%Y-%m-%dT%H:%M:%SZ) ==="
  echo "python: $(python3 --version 2>&1)"
  echo "host: $(uname -a)"
  echo "--- compile ---"
  python3 -m compileall -q tombstone_tier tests
  echo "compile OK"
  echo "--- unit tests ---"
  python3 -m unittest discover -s tests -v
  echo
  echo "--- SLO scenario ---"
  python3 -m tombstone_tier check --json-out artifacts/verification-report.json
  echo
  echo "=== VERIFY OK ==="
} 2>&1 | tee "$LOG_PATH"

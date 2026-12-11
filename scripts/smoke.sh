#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PORT="${PORT:-18080}"
ADDR="127.0.0.1:${PORT}"
BASE="http://${ADDR}"
RUN_DIR="$(mktemp -d)"
SERVER_PID=""

cleanup() {
  if [[ -n "${SERVER_PID}" ]]; then
    kill "${SERVER_PID}" 2>/dev/null || true
    wait "${SERVER_PID}" 2>/dev/null || true
  fi
  rm -rf "${RUN_DIR}"
}
trap cleanup EXIT

cd "${ROOT}"
go build -o "${RUN_DIR}/patchgate" ./cmd/patchgate
go build -o "${RUN_DIR}/loadgen" ./cmd/loadgen

"${RUN_DIR}/patchgate" -addr "${ADDR}" -max-acceptance 20s >"${RUN_DIR}/server.log" 2>&1 &
SERVER_PID=$!

for _ in $(seq 1 50); do
  if curl -fsS "${BASE}/healthz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.1
done
curl -fsS "${BASE}/healthz" >/dev/null

curl -fsS -X POST "${BASE}/admin/patch/accept" >"${RUN_DIR}/accept.json"
"${RUN_DIR}/loadgen" -url "${BASE}/v1/pricing" -duration 8s -concurrency 8 \
  | tee "${RUN_DIR}/accept-load.txt"
curl -fsS "${BASE}/admin/patch/status" | tee "${RUN_DIR}/ready.json"
echo
grep -q '"phase":"ready"' "${RUN_DIR}/ready.json"
grep -q 'statuses=map\[200:' "${RUN_DIR}/accept-load.txt"

curl -fsS -X POST "${BASE}/admin/patch/promote" >"${RUN_DIR}/promote.json"
"${RUN_DIR}/loadgen" -url "${BASE}/v1/pricing" -duration 3s -concurrency 8 \
  | tee "${RUN_DIR}/promoted-load.txt"
grep -q 'statuses=map\[200:' "${RUN_DIR}/promoted-load.txt"
grep -q 'versions=map\[v2:' "${RUN_DIR}/promoted-load.txt"

curl -fsS -X POST "${BASE}/admin/patch/rollback" | tee "${RUN_DIR}/rollback.json"
echo
grep -q '"phase":"rolled_back"' "${RUN_DIR}/rollback.json"
grep -q '"rollback_within_sla":true' "${RUN_DIR}/rollback.json"

"${RUN_DIR}/loadgen" -url "${BASE}/v1/pricing" -duration 2s -concurrency 8 \
  | tee "${RUN_DIR}/rollback-load.txt"
grep -q 'statuses=map\[200:' "${RUN_DIR}/rollback-load.txt"
grep -q 'versions=map\[v1:' "${RUN_DIR}/rollback-load.txt"

echo "smoke: ok"

#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TMPDIR_BENCH="$(mktemp -d)"
SOCKET="$TMPDIR_BENCH/stackbudget.sock"
CONTROL="${CONTROL:-127.0.0.1:19097}"
SERVER_PROCS="${SERVER_PROCS:-14}"
LOAD_PROCS="${LOAD_PROCS:-6}"
CONNECTIONS="${CONNECTIONS:-4096}"
REQUESTS="${REQUESTS:-100000}"
WORK_US="${WORK_US:-0}"
OUT="${OUT:-$ROOT/artifacts/benchmark.json}"

mkdir -p "$ROOT/bin" "$ROOT/artifacts"
cd "$ROOT"
go build -o bin/stacksrv ./cmd/stacksrv
go build -o bin/stackload ./cmd/stackload

GOMAXPROCS="$SERVER_PROCS" ./bin/stacksrv \
  -listen "unix://$SOCKET" \
  -control "$CONTROL" \
  -budget-mb 512 \
  -low-wait 10s \
  >"$TMPDIR_BENCH/server.log" 2>&1 &
SERVER_PID=$!
cleanup() {
  kill "$SERVER_PID" 2>/dev/null || true
  wait "$SERVER_PID" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

for _ in $(seq 1 100); do
  if curl -fsS "http://$CONTROL/healthz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.02
done
if ! curl -fsS "http://$CONTROL/healthz" >/dev/null; then
  cat "$TMPDIR_BENCH/server.log"
  exit 1
fi

GOMAXPROCS="$LOAD_PROCS" ./bin/stackload \
  -addr "unix://$SOCKET" \
  -control "$CONTROL" \
  -connections "$CONNECTIONS" \
  -requests "$REQUESTS" \
  -priority high \
  -class compact \
  -work-us "$WORK_US" \
  -min-success 0.9999 \
  -max-p99 180ms \
  -max-stack-mb 512 \
  -json-out "$OUT"

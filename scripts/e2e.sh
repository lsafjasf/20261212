#!/usr/bin/env bash
# Boots a real netd binary and exercises runtime tier switching over HTTP
# while data-plane traffic continues, then shuts the service down.
set -euo pipefail

cd "$(dirname "$0")/.."

DATA_ADDR="127.0.0.1:9201"
ADMIN_ADDR="127.0.0.1:9202"

go build -o /tmp/netd-acceptance ./cmd/netd
nohup /tmp/netd-acceptance -listen "$DATA_ADDR" -admin "$ADMIN_ADDR" \
  >/tmp/netd-acceptance.log 2>&1 &
NETD_PID=$!
trap 'kill "$NETD_PID" 2>/dev/null || true' EXIT

for _ in $(seq 1 50); do
  if curl -sf "http://$ADMIN_ADDR/status" >/dev/null; then break; fi
  sleep 0.1
done

DATA="$DATA_ADDR" ADMIN="http://$ADMIN_ADDR" go run ./cmd/e2e

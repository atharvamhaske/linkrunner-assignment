#!/usr/bin/env bash
# End-to-end demo: chaos receiver + ingest service + a burst of ordered events.
# Watch the chaos receiver log: per-user ids arrive strictly in order despite
# 500s, slow responses, and timeouts.
set -euo pipefail
cd "$(dirname "$0")/.."

cleanup() { kill 0 2>/dev/null || true; }
trap cleanup EXIT

echo "==> starting chaos receiver on :9000 (seed=42)"
go run ./chaos/receiver.go --seed=43 &
sleep 1

echo "==> starting ingest service on :8080"
go run . --db demo.db &
sleep 1

echo "==> sending events"
N=10 ./scripts/send.sh

echo "==> waiting for backlog to drain"
for _ in $(seq 1 60); do
  pending=$(curl -s http://localhost:8080/healthz | sed 's/.*\"pending\":\([0-9]*\).*/\1/')
  echo "pending: $pending"
  [ "$pending" = "0" ] && break
  sleep 1
done

echo "==> done; sending SIGTERM to demonstrate graceful shutdown"

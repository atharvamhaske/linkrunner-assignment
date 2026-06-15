#!/usr/bin/env bash
# Posts N events each for a few users to the ingest service, in order.
# Usage: HOST=http://localhost:8080 N=10 ./scripts/send.sh
set -euo pipefail

HOST="${HOST:-http://localhost:8080}"
N="${N:-10}"
USERS=(alice bob carol)
RUN="$(date +%s)" # unique ids per run so re-runs aren't all duplicates

for i in $(seq 1 "$N"); do
  for u in "${USERS[@]}"; do
    ts="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    curl -s -X POST "$HOST/events" \
      -H 'Content-Type: application/json' \
      -d "{\"id\":\"evt-$RUN-$u-$i\",\"user_id\":\"$u\",\"event_type\":\"click\",\"timestamp\":\"$ts\",\"payload\":{\"n\":$i}}"
    echo
  done
done

echo "sent $((N * ${#USERS[@]})) events"
echo "backlog: $(curl -s "$HOST/healthz")"

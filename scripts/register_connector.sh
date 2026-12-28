#!/usr/bin/env bash
# Register (or update) the Debezium Postgres connector with Kafka Connect.
set -euo pipefail
cd "$(dirname "$0")/.."

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
TOPIC="bank.public.transactions"

# Create the CDC topic up front. Debezium would only create it on the first change in Postgres, so a
# consumer (Spark) started before any data would fail with UnknownTopicOrPartition.
# 1 partition keeps all changes in one total order (fine for this volume); 7-day retention.
if docker compose exec -T redpanda rpk topic describe "$TOPIC" >/dev/null 2>&1; then
  echo "Topic $TOPIC already exists"
else
  docker compose exec -T redpanda rpk topic create "$TOPIC" --partitions 1 --replicas 1 \
    --topic-config retention.ms=604800000
fi

echo "Waiting for Kafka Connect at $CONNECT_URL ..."
until curl -sf "$CONNECT_URL/connectors" >/dev/null; do sleep 3; done

NAME=$(python3 -c 'import json;print(json.load(open("connect/register-postgres.json"))["name"])')
CONFIG=$(python3 -c 'import json;print(json.dumps(json.load(open("connect/register-postgres.json"))["config"]))')

# PUT /connectors/<name>/config creates or updates idempotently
curl -sf -X PUT -H "Content-Type: application/json" \
  --data "$CONFIG" "$CONNECT_URL/connectors/$NAME/config" >/dev/null

sleep 3
curl -s "$CONNECT_URL/connectors/$NAME/status"
echo

#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

wait_for_clickhouse() {
  for _ in $(seq 1 30); do
    if docker compose exec -T clickhouse clickhouse-client       --query "SELECT 1" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "ClickHouse did not become ready in time." >&2
  return 1
}

wait_for_table() {
  for _ in $(seq 1 30); do
    if docker compose exec -T clickhouse clickhouse-client \
      --query "EXISTS TABLE demo.orders" 2>/dev/null | grep -qx 1; then
      return 0
    fi
    sleep 1
  done
  echo "demo.orders table was not created in time." >&2
  return 1
}

wait_for_clickhouse
wait_for_table

docker compose exec -T clickhouse clickhouse-client   --query "TRUNCATE TABLE demo.orders"

docker compose exec -T kafka kafka-console-producer \
  --bootstrap-server kafka:9092 \
  --topic orders <<'JSON'
{"id":"1","customer":"alice","amount":42.5,"created_at":"2026-12-31 01:00:00.000"}
{"id":"2","customer":"bob","amount":17.25,"created_at":"2026-12-31 01:00:01.000"}
{"id":"3","customer":"carol","amount":100.0,"created_at":"2026-12-31 01:00:02.000"}
JSON

echo "Waiting for ClickHouse to consume messages..."
count=0
for _ in $(seq 1 20); do
  count=$(docker compose exec -T clickhouse clickhouse-client \
    --query "SELECT count() FROM demo.orders" | tr -d '[:space:]')
  if [ "$count" -ge 3 ]; then
    break
  fi
  sleep 1
done

if [ "$count" -lt 3 ]; then
  echo "Timed out waiting for messages: demo.orders has ${count} rows." >&2
  exit 1
fi

matched=$(docker compose exec -T clickhouse clickhouse-client \
  --query "SELECT uniqExact(id) FROM demo.orders WHERE id IN ('1', '2', '3')" | tr -d '[:space:]')
if [ "$matched" -ne 3 ]; then
  echo "Expected ids 1, 2, 3 in demo.orders, found ${matched}." >&2
  exit 1
fi

docker compose exec -T clickhouse clickhouse-client \
  --query "SELECT id, customer, amount, created_at FROM demo.orders ORDER BY created_at FORMAT PrettyCompact"

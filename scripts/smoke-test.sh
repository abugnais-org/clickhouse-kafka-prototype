#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

docker compose exec -T kafka kafka-console-producer \
  --bootstrap-server kafka:9092 \
  --topic orders <<'JSON'
{"id":"1","customer":"alice","amount":42.5,"created_at":"2026-12-31 01:00:00.000"}
{"id":"2","customer":"bob","amount":17.25,"created_at":"2026-12-31 01:00:01.000"}
{"id":"3","customer":"carol","amount":100.0,"created_at":"2026-12-31 01:00:02.000"}
JSON

echo "Waiting for ClickHouse to consume messages..."
for _ in $(seq 1 20); do
  count=$(docker compose exec -T clickhouse clickhouse-client \
    --query "SELECT count() FROM demo.orders" | tr -d '[:space:]')
  if [ "$count" -ge 3 ]; then
    break
  fi
  sleep 1
done

docker compose exec -T clickhouse clickhouse-client \
  --query "SELECT id, customer, amount, created_at FROM demo.orders ORDER BY created_at FORMAT PrettyCompact"

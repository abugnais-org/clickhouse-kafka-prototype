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

# Wait for the ClickHouse Kafka consumer to be partition-assigned before producing.
# Without this, messages produced on a cold start can time out because the consumer
# has not yet joined the consumer group and been assigned partitions.
wait_for_consumer_assignment() {
  for _ in $(seq 1 60); do
    local assigned
    assigned=$(docker compose exec -T clickhouse clickhouse-client \
      --query "SELECT count() FROM system.kafka_consumers WHERE database = 'demo' AND table = 'orders_queue' AND is_currently_used = 1 AND length(assignments) > 0" 2>/dev/null || true)
    assigned="${assigned//[^0-9]/}"
    assigned="${assigned:-0}"
    if [ "$assigned" -ge 1 ]; then
      return 0
    fi
    sleep 1
  done
  echo "ClickHouse Kafka consumer was not partition-assigned in time." >&2
  return 1
}

wait_for_consumer_assignment || exit 1

docker compose exec -T clickhouse clickhouse-client   --query "TRUNCATE TABLE demo.orders"

docker compose exec -T kafka kafka-console-producer \
  --bootstrap-server kafka:9092 \
  --topic orders <<'JSON'
{"id":"1","customer":"alice","amount":42.5,"created_at":"2026-12-31 01:00:00.000"}
{"id":"2","customer":"bob","amount":17.25,"created_at":"2026-12-31 01:00:01.000"}
{"id":"3","customer":"carol","amount":100.0,"created_at":"2026-12-31 01:00:02.000"}
JSON

echo "Waiting for ClickHouse to consume messages..."
matched=0
for _ in $(seq 1 20); do
  matched=$(docker compose exec -T clickhouse clickhouse-client \
    --query "SELECT uniqExact(id) FROM demo.orders WHERE id IN ('1', '2', '3')" | tr -d '[:space:]')
  if [ "$matched" -ge 3 ]; then
    break
  fi
  sleep 1
done

if [ "$matched" -lt 3 ]; then
  echo "Timed out waiting for messages: found ${matched} distinct ids." >&2
  exit 1
fi

echo "Publishing a duplicate id=1 with a newer timestamp to exercise ReplacingMergeTree..."
docker compose exec -T kafka kafka-console-producer \
  --bootstrap-server kafka:9092 \
  --topic orders <<'JSON'
{"id":"1","customer":"alice","amount":99.0,"created_at":"2026-12-31 01:00:03.000"}
JSON

updated=0
for _ in $(seq 1 20); do
  updated=$(docker compose exec -T clickhouse clickhouse-client \
    --query "SELECT count() FROM demo.orders FINAL WHERE id = '1' AND amount = 99.0" | tr -d '[:space:]')
  if [ "$updated" -ge 1 ]; then
    break
  fi
  sleep 1
done

if [ "$updated" -lt 1 ]; then
  echo "Timed out waiting for the updated id=1 row." >&2
  exit 1
fi

raw_count=$(docker compose exec -T clickhouse clickhouse-client \
  --query "SELECT count() FROM demo.orders" | tr -d '[:space:]')
dedup_count=$(docker compose exec -T clickhouse clickhouse-client \
  --query "SELECT count() FROM demo.orders FINAL WHERE id IN ('1', '2', '3')" | tr -d '[:space:]')
echo "Raw rows: ${raw_count}; deduplicated rows for ids 1-3 (FINAL): ${dedup_count}"

if [ "$dedup_count" -ne 3 ]; then
  echo "Expected FINAL to deduplicate ids 1, 2, 3 to 3 rows, found ${dedup_count}." >&2
  exit 1
fi

docker compose exec -T clickhouse clickhouse-client \
  --query "SELECT id, customer, amount, created_at FROM demo.orders FINAL ORDER BY id FORMAT PrettyCompact"

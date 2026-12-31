# ClickHouse Kafka table prototype

Experimenting with ClickHouse's [Kafka table engine](https://clickhouse.com/docs/reference/engines/table-engines/integrations/kafka).

```text
Kafka topic "orders"
  -> demo.orders_queue (Kafka engine table; stream consumer, stores no rows)
  -> demo.orders_mv (materialized view)
  -> demo.orders (ReplacingMergeTree keyed by id; stores the rows)
```

## Run it

Requires Docker with Compose v2.

```bash
docker compose up -d
./scripts/smoke-test.sh
```

The smoke test publishes three JSON orders to Kafka, waits for ClickHouse to consume them, then publishes a duplicate `id=1` with a newer `created_at` and a higher amount. `ReplacingMergeTree` collapses the duplicate by key once merged/queried with `FINAL`. Typical output:

```text
Raw rows: 4; deduplicated rows for ids 1-3 (FINAL): 3
┌─id─┬─customer─┬─amount─┬──────────────created_at─┐
│ 1  │ alice    │     99 │ 2026-12-31 01:00:03.000 │
│ 2  │ bob      │  17.25 │ 2026-12-31 01:00:01.000 │
│ 3  │ carol    │    100 │ 2026-12-31 01:00:02.000 │
└────┴──────────┴────────┴─────────────────────────┘
```

The raw row count is illustrative: it can be 3 or 4 depending on whether a background merge already collapsed the duplicate, or higher after at-least-once retries. The `FINAL` count for ids 1-3 must be 3, and the smoke test fails otherwise.

Query it yourself:

```bash
docker compose exec clickhouse clickhouse-client \
  --query "SELECT * FROM demo.orders FINAL ORDER BY id"
```

Inspect duplicates and deduplicate on read:

```bash
# See how many raw rows exist per id before background merges:
docker compose exec clickhouse clickhouse-client \
  --query "SELECT id, count() AS rows FROM demo.orders GROUP BY id ORDER BY id"

# FINAL applies ReplacingMergeTree deduplication at query time:
docker compose exec clickhouse clickhouse-client \
  --query "SELECT id, customer, amount, created_at FROM demo.orders FINAL ORDER BY id"
```

Produce another message into the topic:

```bash
docker compose exec -T kafka kafka-console-producer \
  --bootstrap-server kafka:9092 --topic orders <<'JSON'
{"id":"4","customer":"dave","amount":9.99,"created_at":"2026-12-31 01:00:03.000"}
JSON
```

Inspect the consumer and destination tables:

```bash
docker compose exec clickhouse clickhouse-client --query "SELECT * FROM system.kafka_consumers FORMAT Vertical"
docker compose exec clickhouse clickhouse-client --query "SELECT * FROM demo.orders"
```

Stop and delete volumes (including the ClickHouse data and Kafka logs):

```bash
docker compose down -v
```

## Files

- `docker-compose.yml` — single-node KRaft Kafka and ClickHouse.
- `clickhouse/init.sql` — database, `ReplacingMergeTree` destination table, Kafka engine table, materialized view.
- `scripts/smoke-test.sh` — publishes sample orders and verifies they land in ClickHouse.

## Notes

- The Kafka engine table itself does not store data; the materialized view is what copies each batch into `demo.orders`.
- Delivery is at least once, not exactly once: a crash between insert and offset commit can replay a batch. `demo.orders` is a `ReplacingMergeTree(created_at)` keyed by `id`, so duplicate ids eventually collapse to the row with the latest `created_at`; use `FINAL` (or `argMax` by `created_at`) when querying to get deduplicated results before background merges finish.
- `kafka_skip_broken_messages = 10` skips up to 10 malformed JSON messages per batch so one bad message does not stall the consumer.
- ClickHouse (8123/9000) and Kafka (29092) are bound to `127.0.0.1` only; adjust `docker-compose.yml` if you need remote access.
- A one-shot `kafka-init` service creates the `orders` topic before ClickHouse starts.
- The init SQL runs only when the ClickHouse data volume is first created. After changing `clickhouse/init.sql` — including the switch from `MergeTree` to `ReplacingMergeTree` — run `docker compose down -v` and start again; otherwise an existing volume keeps the old schema.
- Kafka advertises `kafka:9092` to containers and `localhost:29092` to the host (for host-side producers such as `kcat`). The ClickHouse config points at `kafka:9092`.
- The smoke test truncates `demo.orders` before producing, so stale rows from an earlier run do not hide a broken pipeline.
- `kafka_group_name` (`clickhouse_orders`) is the ClickHouse consumer group. Reset offsets by truncating `demo.orders` and recreating the view/table with a new group name if needed.

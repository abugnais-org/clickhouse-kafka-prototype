# ClickHouse Kafka table prototype

Experimenting with ClickHouse's [Kafka table engine](https://clickhouse.com/docs/reference/engines/table-engines/integrations/kafka).

```text
Kafka topic "orders"
  -> demo.orders_queue (Kafka engine table; stream consumer, stores no rows)
  -> demo.orders_mv (materialized view)
  -> demo.orders (MergeTree table; stores the rows)
```

## Run it

Requires Docker with Compose v2.

```bash
docker compose up -d
./scripts/smoke-test.sh
```

The smoke test publishes three JSON orders to Kafka and waits for ClickHouse to consume them into `demo.orders`. Expected output:

```text
┌─id─┬─customer─┬─amount─┬──────────────created_at─┐
│ 1  │ alice    │   42.5 │ 2026-12-31 01:00:00.000 │
│ 2  │ bob      │  17.25 │ 2026-12-31 01:00:01.000 │
│ 3  │ carol    │    100 │ 2026-12-31 01:00:02.000 │
└────┴──────────┴────────┴─────────────────────────┘
```

Query it yourself:

```bash
docker compose exec clickhouse clickhouse-client \
  --query "SELECT * FROM demo.orders ORDER BY created_at"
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
- `clickhouse/init.sql` — database, MergeTree table, Kafka engine table, materialized view.
- `scripts/smoke-test.sh` — publishes sample orders and verifies they land in ClickHouse.

## Notes

- The Kafka engine table itself does not store data; the materialized view is what copies each batch into `demo.orders`.
- `kafka_skip_broken_messages = 10` skips up to 10 malformed JSON messages per batch so one bad message does not stall the consumer.
- ClickHouse (8123/9000) and Kafka (29092) are bound to `127.0.0.1` only; adjust `docker-compose.yml` if you need remote access.
- A one-shot `kafka-init` service creates the `orders` topic before ClickHouse starts.
- The init SQL runs only when the ClickHouse data volume is first created. After changing `clickhouse/init.sql`, run `docker compose down -v` and start again.
- Kafka advertises `kafka:9092` to containers and `localhost:29092` to the host (for host-side producers such as `kcat`). The ClickHouse config points at `kafka:9092`.
- The smoke test truncates `demo.orders` before producing, so stale rows from an earlier run do not hide a broken pipeline.
- `kafka_group_name` (`clickhouse_orders`) is the ClickHouse consumer group. Reset offsets by truncating `demo.orders` and recreating the view/table with a new group name if needed.

# ClickHouse Kafka table prototype

Experimenting with ClickHouse's [Kafka table engine](https://clickhouse.com/docs/reference/engines/table-engines/integrations/kafka).

Intended pipeline:

```text
Kafka topic
  -> ClickHouse Kafka engine table (stream consumer; does not store rows)
  -> Materialized view
  -> MergeTree table (stored data)
```

## Status

Initial scaffolding. Add the Docker Compose stack, table DDL, and producer/consumer test scripts here.

CREATE DATABASE IF NOT EXISTS demo;

-- Destination table that stores the consumed rows.
CREATE TABLE IF NOT EXISTS demo.orders
(
    id String,
    customer String,
    amount Float64,
    created_at DateTime64(3, 'UTC')
)
ENGINE = MergeTree
ORDER BY (created_at, id);

-- Kafka engine table: streams from the topic, does not store rows itself.
CREATE TABLE IF NOT EXISTS demo.orders_queue
(
    id String,
    customer String,
    amount Float64,
    created_at DateTime64(3, 'UTC')
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'orders',
    kafka_group_name = 'clickhouse_orders',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_max_block_size = 1000,
    kafka_skip_broken_messages = 10;

-- Move each Kafka message into the MergeTree table as it arrives.
CREATE MATERIALIZED VIEW IF NOT EXISTS demo.orders_mv
TO demo.orders
AS
SELECT id, customer, amount, created_at
FROM demo.orders_queue;

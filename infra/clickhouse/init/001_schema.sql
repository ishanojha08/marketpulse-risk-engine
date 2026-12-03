CREATE DATABASE IF NOT EXISTS market;

-- ReplacingMergeTree + SELECT ... FINAL avoids double counting when Kafka
-- replays at-least-once window results. This is eventual idempotence at the
-- serving layer, not exactly-once delivery to ClickHouse.
CREATE TABLE IF NOT EXISTS market.market_bars (
    symbol LowCardinality(String),
    window_start_ms UInt64,
    window_end_ms UInt64,
    trade_count UInt64,
    total_volume UInt64,
    notional_units Int64,
    low_price_units UInt64,
    high_price_units UInt64,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(ingested_at)
ORDER BY (symbol, window_start_ms);

CREATE TABLE IF NOT EXISTS market.portfolio_flow (
    portfolio_id LowCardinality(String),
    symbol LowCardinality(String),
    window_start_ms UInt64,
    window_end_ms UInt64,
    fill_count UInt64,
    gross_notional_units Int64,
    net_cash_flow_units Int64,
    net_quantity Int64,
    limit_breached UInt8,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(ingested_at)
ORDER BY (portfolio_id, symbol, window_start_ms);

CREATE TABLE IF NOT EXISTS market.invalid_events (
    source LowCardinality(String),
    event_id String,
    reason String,
    event_time_ms UInt64,
    received_at DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = MergeTree ORDER BY (source, received_at, event_id);

CREATE TABLE IF NOT EXISTS market.kafka_market_bars (
    symbol String, window_start_ms UInt64, window_end_ms UInt64,
    trade_count UInt64, total_volume UInt64, notional_units Int64,
    low_price_units UInt64, high_price_units UInt64
) ENGINE = Kafka SETTINGS kafka_broker_list = 'redpanda:9092',
    kafka_topic_list = 'market.bars', kafka_group_name = 'clickhouse-marketpulse-bars',
    kafka_format = 'JSONEachRow', kafka_num_consumers = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS market.mv_bars TO market.market_bars AS
SELECT symbol, window_start_ms, window_end_ms, trade_count, total_volume,
       notional_units, low_price_units, high_price_units
FROM market.kafka_market_bars;

CREATE TABLE IF NOT EXISTS market.kafka_portfolio_flow (
    portfolio_id String, symbol String, window_start_ms UInt64, window_end_ms UInt64,
    fill_count UInt64, gross_notional_units Int64, net_cash_flow_units Int64,
    net_quantity Int64, limit_breached UInt8
) ENGINE = Kafka SETTINGS kafka_broker_list = 'redpanda:9092',
    kafka_topic_list = 'portfolio.flow', kafka_group_name = 'clickhouse-marketpulse-flow',
    kafka_format = 'JSONEachRow', kafka_num_consumers = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS market.mv_flow TO market.portfolio_flow AS
SELECT portfolio_id, symbol, window_start_ms, window_end_ms,
       fill_count, gross_notional_units, net_cash_flow_units,
       net_quantity, limit_breached
FROM market.kafka_portfolio_flow;

CREATE TABLE IF NOT EXISTS market.kafka_invalid_events (
    source String, event_id String, reason String, event_time_ms UInt64
) ENGINE = Kafka SETTINGS kafka_broker_list = 'redpanda:9092',
    kafka_topic_list = 'market.quarantine', kafka_group_name = 'clickhouse-marketpulse-invalid',
    kafka_format = 'JSONEachRow', kafka_num_consumers = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS market.mv_invalid TO market.invalid_events AS
SELECT source, event_id, reason, event_time_ms FROM market.kafka_invalid_events;

-- Keep the highest fill_count version of each keyed cumulative position.
-- This is a materialized upsert view, not an exchange mark-to-market valuation.
CREATE TABLE IF NOT EXISTS market.portfolio_positions (
    portfolio_id LowCardinality(String),
    symbol LowCardinality(String),
    net_quantity Int64,
    cumulative_net_cash_flow_units Int64,
    fill_count UInt64
) ENGINE = ReplacingMergeTree(fill_count)
ORDER BY (portfolio_id, symbol);

CREATE TABLE IF NOT EXISTS market.kafka_positions (
    portfolio_id String, symbol String, net_quantity Int64,
    cumulative_net_cash_flow_units Int64, fill_count UInt64
) ENGINE = Kafka SETTINGS kafka_broker_list = 'redpanda:9092',
    kafka_topic_list = 'portfolio.positions', kafka_group_name = 'clickhouse-marketpulse-positions',
    kafka_format = 'JSONEachRow', kafka_num_consumers = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS market.mv_positions TO market.portfolio_positions AS
SELECT portfolio_id, symbol, net_quantity, cumulative_net_cash_flow_units, fill_count
FROM market.kafka_positions;

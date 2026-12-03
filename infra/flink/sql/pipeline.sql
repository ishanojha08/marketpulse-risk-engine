-- MarketPulse Flink 1.20 SQL pipeline. Kafka SQL connector 3.4.0-1.20 is
-- installed by infra/flink/Dockerfile. All times are UTC epoch milliseconds.
-- This job emits completed one-minute EVENT-TIME windows (not sub-second bars).
SET 'table.local-time-zone' = 'UTC';
SET 'pipeline.name' = 'MarketPulse event-time risk analytics';
SET 'execution.checkpointing.interval' = '15 s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'table.exec.source.idle-timeout' = '10 s';
SET 'parallelism.default' = '2';

CREATE TABLE market_ticks (
  event_id STRING,
  symbol STRING,
  event_time_ms BIGINT,
  ingest_time_ms BIGINT,
  price_units BIGINT,
  size BIGINT,
  `type` STRING,
  event_ts AS TO_TIMESTAMP_LTZ(event_time_ms, 3),
  proc_time AS PROCTIME(),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '5' SECOND
) WITH (
  'connector'='kafka', 'topic'='market.ticks',
  'properties.bootstrap.servers'='redpanda:9092',
  'properties.group.id'='marketpulse-flink-ticks',
  'scan.startup.mode'='earliest-offset',
  'format'='json', 'json.ignore-parse-errors'='true'
);

CREATE TABLE portfolio_fills (
  event_id STRING,
  portfolio_id STRING,
  symbol STRING,
  side STRING,
  event_time_ms BIGINT,
  ingest_time_ms BIGINT,
  price_units BIGINT,
  quantity BIGINT,
  `type` STRING,
  event_ts AS TO_TIMESTAMP_LTZ(event_time_ms, 3),
  proc_time AS PROCTIME(),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '5' SECOND
) WITH (
  'connector'='kafka', 'topic'='portfolio.fills',
  'properties.bootstrap.servers'='redpanda:9092',
  'properties.group.id'='marketpulse-flink-fills',
  'scan.startup.mode'='earliest-offset',
  'format'='json', 'json.ignore-parse-errors'='true'
);

CREATE TABLE out_bars (
  symbol STRING, window_start_ms BIGINT, window_end_ms BIGINT,
  trade_count BIGINT, total_volume BIGINT, notional_units BIGINT,
  low_price_units BIGINT, high_price_units BIGINT
) WITH (
  'connector'='kafka', 'topic'='market.bars',
  'properties.bootstrap.servers'='redpanda:9092',
  'format'='json', 'sink.delivery-guarantee'='at-least-once'
);

CREATE TABLE out_flow (
  portfolio_id STRING, symbol STRING,
  window_start_ms BIGINT, window_end_ms BIGINT,
  fill_count BIGINT, gross_notional_units BIGINT,
  net_cash_flow_units BIGINT, net_quantity BIGINT, limit_breached BIGINT
) WITH (
  'connector'='kafka', 'topic'='portfolio.flow',
  'properties.bootstrap.servers'='redpanda:9092',
  'format'='json', 'sink.delivery-guarantee'='at-least-once'
);

-- Upsert Kafka is the actual keyed portfolio-position state output. Its
-- JSON payload includes portfolio_id and symbol so ClickHouse can consume values.
CREATE TABLE out_positions (
  portfolio_id STRING, symbol STRING, net_quantity BIGINT,
  cumulative_net_cash_flow_units BIGINT, fill_count BIGINT,
  PRIMARY KEY (portfolio_id, symbol) NOT ENFORCED
) WITH (
  'connector'='upsert-kafka', 'topic'='portfolio.positions',
  'properties.bootstrap.servers'='redpanda:9092',
  'key.format'='json', 'value.format'='json',
  'value.fields-include'='ALL',
  'sink.delivery-guarantee'='at-least-once'
);

CREATE TABLE out_invalid (
  source STRING, event_id STRING, reason STRING, event_time_ms BIGINT
) WITH (
  'connector'='kafka', 'topic'='market.quarantine',
  'properties.bootstrap.servers'='redpanda:9092',
  'format'='json', 'sink.delivery-guarantee'='at-least-once'
);

-- Deduplication keeps first arrival for each ID. This is stateful and may grow
-- indefinitely: the full production design should implement state TTL keyed
-- to the finite replay horizon. This demo runs bounded replay datasets.
CREATE TEMPORARY VIEW good_ticks AS
SELECT event_id, symbol, event_ts, event_time_ms, price_units, size
FROM (
  SELECT event_id, symbol, event_ts, event_time_ms, price_units, size,
    ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proc_time ASC) AS row_num
  FROM market_ticks
  WHERE event_id IS NOT NULL AND symbol IS NOT NULL
    AND price_units > 0 AND size > 0 AND event_time_ms > 0
    AND `type` = 'tick'
) WHERE row_num = 1;

CREATE TEMPORARY VIEW good_fills AS
SELECT event_id, portfolio_id, symbol, side, event_ts, event_time_ms, price_units, quantity
FROM (
  SELECT event_id, portfolio_id, symbol, side, event_ts, event_time_ms,
    price_units, quantity,
    ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proc_time ASC) AS row_num
  FROM portfolio_fills
  WHERE event_id IS NOT NULL AND portfolio_id IS NOT NULL AND symbol IS NOT NULL
    AND (side = 'BUY' OR side = 'SELL') AND price_units > 0 AND quantity > 0
    AND event_time_ms > 0 AND `type` = 'fill'
) WHERE row_num = 1;

-- All outputs are computed within one Flink statement set so the optimizer can
-- reuse source scans. UNIX_TIMESTAMP returns epoch seconds in UTC (we set UTC).
EXECUTE STATEMENT SET
BEGIN
  INSERT INTO out_bars
  SELECT symbol,
    UNIX_TIMESTAMP(CAST(window_start AS STRING)) * 1000,
    UNIX_TIMESTAMP(CAST(window_end AS STRING)) * 1000,
    COUNT(*), SUM(size), SUM(price_units * size),
    MIN(price_units), MAX(price_units)
  FROM TABLE(TUMBLE(TABLE good_ticks, DESCRIPTOR(event_ts), INTERVAL '1' MINUTE))
  GROUP BY symbol, window_start, window_end;

  INSERT INTO out_flow
  SELECT portfolio_id, symbol,
    UNIX_TIMESTAMP(CAST(window_start AS STRING)) * 1000,
    UNIX_TIMESTAMP(CAST(window_end AS STRING)) * 1000,
    COUNT(*), SUM(price_units * quantity),
    SUM(CASE WHEN side = 'BUY' THEN -price_units * quantity
             ELSE price_units * quantity END),
    SUM(CASE WHEN side = 'BUY' THEN quantity ELSE -quantity END),
    CASE WHEN SUM(price_units * quantity) > 2500000000 THEN 1 ELSE 0 END
  FROM TABLE(TUMBLE(TABLE good_fills, DESCRIPTOR(event_ts), INTERVAL '1' MINUTE))
  GROUP BY portfolio_id, symbol, window_start, window_end;

  -- A truly stateful, unbounded position inventory keyed by portfolio/security.
  -- This aggregates executed share quantities and cash flows from fills;
  -- it does NOT mark positions to live market quotes or calculate VaR.
  INSERT INTO out_positions
  SELECT portfolio_id, symbol,
    SUM(CASE WHEN side = 'BUY' THEN quantity ELSE -quantity END),
    SUM(CASE WHEN side = 'BUY' THEN -price_units * quantity ELSE price_units * quantity END),
    COUNT(*)
  FROM good_fills
  GROUP BY portfolio_id, symbol;

  INSERT INTO out_invalid
  SELECT 'tick', COALESCE(event_id, 'unknown'), 'invalid tick fields',
         COALESCE(event_time_ms, 0)
  FROM market_ticks
  WHERE event_id IS NULL OR symbol IS NULL OR price_units IS NULL OR price_units <= 0
    OR size IS NULL OR size <= 0 OR event_time_ms IS NULL OR event_time_ms <= 0
    OR `type` IS NULL OR `type` <> 'tick';

  INSERT INTO out_invalid
  SELECT 'fill', COALESCE(event_id, 'unknown'), 'invalid fill fields',
         COALESCE(event_time_ms, 0)
  FROM portfolio_fills
  WHERE event_id IS NULL OR portfolio_id IS NULL OR symbol IS NULL
    OR side IS NULL OR (side <> 'BUY' AND side <> 'SELL')
    OR price_units IS NULL OR price_units <= 0
    OR quantity IS NULL OR quantity <= 0 OR event_time_ms IS NULL OR event_time_ms <= 0
    OR `type` IS NULL OR `type` <> 'fill';
END;

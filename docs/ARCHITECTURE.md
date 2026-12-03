# Architecture and data flow

## Three independent axes

1. **Event transport:** A local Redpanda broker speaks Kafka API; the Python
   producer writes messages keyed by symbol. Tick and fill topics are independent.
2. **Event-time computation:** Flink SQL applies a five-second event-time
   watermark, per-event-ID deduplication (scoped to source topic), validation,
   one-minute VWAP/volume aggregation and portfolio trading-flow aggregation.
3. **Position inventory:** Flink maintains unbounded cumulative fill state by
   `(portfolio_id,symbol)` and publishes upsert records to a compactable Kafka
   topic. ClickHouse selects the highest fill-count version for each key.
4. **Analytics serving:** Results flow to Kafka output topics; ClickHouse Kafka
   engine tables and materialized views populate ReplacingMergeTree tables.
   FastAPI exposes parameterized read-only queries and a static dashboard.

```mermaid
flowchart LR
    A[Deterministic synthetic market simulator] --> B[Redpanda / Kafka]
    B --> C[Apache Flink SQL]
    C --> D[Market bars Kafka topic]
    C --> E[Portfolio flow Kafka topic]
    C --> F[Invalid-event topic]
    D --> G[ClickHouse Kafka Engine]
    E --> G
    F --> G
    G --> H[Materialized views + ReplacingMergeTree]
    H --> I[FastAPI REST API]
    I --> J[Interactive dashboard]
    A --> K[Independent Python reference engine]
    H --> L[Distributed comparison tests]
    K --> L
```

## Input streams

The wire format uses integer fixed-point prices denominated in 1/10,000 units
of a synthetic USD-like currency, for exact aggregation and deterministic tests.

**`market.ticks`**: `type`, `event_id`, `symbol`, `event_time_ms`,
`ingest_time_ms`, `price_units`, `size`.

**`portfolio.fills`**: `type`, `event_id`, `portfolio_id`, `symbol`, `side`,
`event_time_ms`, `ingest_time_ms`, `price_units`, `quantity`.

`event_time_ms` is the simulated business-event timestamp, not the Kafka write
time. `ingest_time_ms` is likewise simulated in the generator; do not treat
those fields as measured network delivery times.

## Output formulas

For each `(symbol, minute)`:

- `market_notional_units = Σ(price_units * size)`
- `market_volume = Σ(size)`
- `VWAP = market_notional_units / market_volume / 10,000`
- `min_price_units`, `max_price_units`, `trade_count`

For each `(portfolio_id, symbol, minute)`:

- `gross_notional_units = Σ(price_units * quantity)`
- `net_quantity = Σ(BUY ? +quantity : -quantity)`
- `net_cash_flow_units = Σ(BUY ? -price_units*quantity : +price_units*quantity)`
- `limit_breached = gross_notional_units > 250,000 * 10,000`

Separately, per `(portfolio_id,symbol)` position state accumulates
`net_quantity`, `cumulative_net_cash_flow_units`, and `fill_count` across all
windows. The API can join these positions to the last completed-minute VWAP for
an **indicative** gross market-value view; this is not a live quote feed.

The limit is a **demonstration trading-activity threshold**, not a regulatory
portfolio limit, VaR, real-time position inventory, credit exposure, or a
live marked-to-market portfolio risk estimate.

## Semantics and limitations

- Windows are **event-time** tumbling 60-second windows, final when the
  watermark progresses beyond the window end. The final window may not emit
  without later data; comparisons exclude the trailing open windows.
- The Flink Kafka sinks deliberately use **at-least-once delivery**. Kafka
  output may be replayed on restart. `ReplacingMergeTree ... FINAL` collapses
  completed-window duplicates in served queries; it does not guarantee atomic
  exactly-once delivery across systems.
- First-seen event-ID deduplication uses Flink keyed state and is unbounded in
  this prototype. Running this indefinitely requires a state-TTL policy and
  a documented maximum replay horizon.
- ClickHouse Kafka-engine materialized-view consumption is asynchronous.
- This is a single-broker local test cluster with no high-availability claim.
- Synthetic price paths and generated fills are **not** evidence of actual
  market behavior or investment performance.

## Checkpointing and restoration

Flink state is checkpointed to a Docker volume mounted by JobManager and
TaskManager. A worker restart can be attempted with
`bash scripts/chaos_worker_restart.sh`; that script alone is *not* evidence
of correct recovery. The resulting windows must be compared with the Python
reference engine and recovery evidence saved.

## Design tradeoffs

- **Flink SQL vs. custom Java operators:** SQL exposes event-time/window
  semantics and makes formulas reviewable. Future portfolio inventory joins,
  complex state TTL and custom lateness side outputs may warrant DataStream.
- **ClickHouse vs. a transactional database:** Low-latency analytical scans
  are more appropriate for dashboard queries; `ReplacingMergeTree` has eventual
  merge behavior and requires careful `FINAL` usage for duplicate safety.
- **Fixed-point integers vs. floats:** Deterministic monetary arithmetic and
  exact cross-system comparisons are more valuable than floating convenience.
- **Synthetic data vs. licensed exchange feed:** Completely reproducible,
  legally redistributable, and suitable for injecting duplicates/failure.

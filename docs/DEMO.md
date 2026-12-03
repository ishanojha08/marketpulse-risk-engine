# Five-minute presentation script

The user can reproduce the exact numeric examples without needing a real
broker by running `make demo` first.

1. **The problem:** Trading records arrive continuously and can be duplicated,
   delayed, malformed or replayed after an interruption.
2. **The architecture:** Show source topics, Flink event-time windowing and
   state, ClickHouse Kafka materialized views, read-only API and dashboard.
3. **The synthetic dataset:** Explain the seeded random walk and fills,
   distinguishing demo prices from real market data.
4. **The financial math:** Show VWAP as exact price×volume / volume and the
   BUY/SELL signed cash-flow rules.
5. **Integrity tests:** Show duplicate event-ID replay, invalid-price quarantine,
   event-time reordering, and source-to-target comparison.
6. **Failure demonstration (requires live Docker):** Show successful Flink
   checkpoints, restart a worker, then rerun the reconciliation comparison.
7. **Performance:** Quote only benchmarks actually captured by the relevant
   environment. Do not present a Python reference benchmark as Kafka throughput.
8. **Tradeoffs:** Explain why `ReplacingMergeTree FINAL` is not equivalent
   to transactional exactly-once end-to-end and why unbounded dedup state is
   unsuitable for indefinite production operation.

## Interview challenges worth anticipating

- How do you choose a watermark relative to the late-event distribution?
- What happens to a trade arriving after its minute window closes?
- Why does Kafka partitioning by symbol not guarantee cross-symbol ordering?
- When might an event-ID deduplication map grow without bound?
- How do you prevent duplicate aggregate windows after consumer replay?
- Why is trading-flow notional NOT the same as portfolio market-risk exposure?
- What evidence would be required to claim exactly-once portfolio accounting?
- How would you redesign the pipeline for a low-latency intraday P&L product?

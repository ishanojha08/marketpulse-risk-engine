# Architectural decision records

## ADR-001: Simulated events, not scraped exchange data
**Accepted.** Public ticker labels and randomized prices are reproducible;
no vendor license or real client data is needed. This sacrifices authentic
market microstructure, so no predictive investment claims are made.

## ADR-002: Apache Flink SQL for bounded event-time window analytics
**Accepted.** Source deduplication, 5-second watermarks and minute windows
exercise stateful computation. SQL is inspectable. Long-running deduplication
requires state TTL and custom sink semantics beyond this prototype.

## ADR-003: Kafka-compatible Redpanda as the local broker
**Accepted.** Redpanda exposes the Kafka protocol without a separate ZooKeeper
cluster. This does not prove performance or behavior on every Apache Kafka
version; production deployments should separately certify compatibility.

## ADR-004: ClickHouse materialized views for read serving
**Accepted.** Fast analytical queries over completed windows, incremental
Kafka ingestion. At-least-once output is collapsed by `ReplacingMergeTree FINAL`;
there is no cross-system atomic transaction guarantee.

## ADR-005: Integer fixed-point prices
**Accepted.** Wire and mathematical aggregations use integers denominated in
1/10,000 units. This avoids binary floating-point drift in risk and volume
checks. Guard overflow and currency precision explicitly in a production stack.

## ADR-006: Strict separation between data correctness and scalability
**Accepted.** Unit tests and local throughput measure a Python implementation.
Only executed distributed tests can substantiate Flink/Kafka throughput,
checkpoint recovery and serving-layer correctness.

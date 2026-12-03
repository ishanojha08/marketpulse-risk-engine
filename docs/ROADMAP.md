# Roadmap

## Prototype delivered
- Deterministic market and portfolio-fill streams, fixed-point contracts.
- Python reference engine with VWAP, volume, financial flow and risk signals.
- Flink SQL Kafka source, dedup, watermarks, windows and quarantine.
- ClickHouse materialized views, read API and responsive dashboard.
- Docker Compose, optional Prometheus/Grafana, CI and independent comparator.

## Must verify externally (no Docker runtime in current environment)
1. Docker image availability and Kafka connector compatibility.
2. Flink SQL planner accepts dedup + watermark + TVF composition.
3. ClickHouse Kafka ingestion and materialized views populate all tables.
4. Full source-to-target reconciliation on clean deterministic stream.
5. Checkpoint-aware taskmanager restart recovery while data is in flight.
6. Distributed throughput and measured e2e p95 latency on known hardware.

## Engineering extensions
- Bounded dedup TTL / robust late data quarantine with event-time policy.
- Position/mark-to-market joins with separate quote and fill streams.
- A proper per-portfolio VaR or scenario-stress layer (not presently claimed).
- Object-store archival with strong exactly-once and schema evolution policies.
- Production-grade TLS, secrets, authorization, rate limiting and HA.
- Benchmarked 1M–10M event distributed loads with several trial repeats.

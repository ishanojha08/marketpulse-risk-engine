# Project status

This is a **GitHub-ready, tested Python reference implementation and a prepared
Docker/Flink/ClickHouse distributed integration**, not a verified production
streaming platform.

| Claim | Evidence | Status |
|---|---|---|
| Python generator, fixed-point validation, VWAP and signed flow | Automated Python tests | Verified |
| Python reference checkpoint/restart and integrity checks | Automated tests + `artifacts/local_recovery_verification.json` | Verified locally; not Flink |
| Deterministic generator + reference replay | Local CLI run + output JSON | Verified |
| API implementation and request input validation | Local FastAPI TestClient | Verified |
| Flink SQL source, dedup, windows, keyed positions and Kafka sinks | Source/configuration | Implemented, Docker execution pending |
| ClickHouse Kafka ingest and UI dashboard | Source/configuration | Implemented, Docker execution pending |
| Distributed source-to-target exactness | `scripts/verify_distributed.py` | Not executed |
| Kafka/Flink throughput and p95 latency | No distributed benchmark | Not measured |
| Checkpoint recovery under real worker failure | Shell exercise available | Not tested |
| S3/Iceberg historical storage | Not implemented in this streaming project | Do not claim |

The Python benchmark is **not** evidence of Flink/Kafka scale. The release
checker is deliberately fail-closed without distributed, recovery and latency
evidence. Consult `artifacts/local_verification.json` for concrete results.

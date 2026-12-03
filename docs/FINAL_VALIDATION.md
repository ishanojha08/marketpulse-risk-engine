# Local validation — MarketPulse v0.2 (additional tests)

## Actually executed in this environment

- **99 Python automated tests passed (86 baseline + 13 new checkpoint/recovery tests).** These cover schema validation, deterministic
  events, dedup, event-time grouping in the reference engine, VWAP calculations,
  signed portfolio cash flow, cumulative portfolio positions, risk thresholds,
  archive integrity, API input validation, distributed-output comparison logic,
  and rejection of unverified resume claims.
- `compileall` compiled Python source and scripts successfully.
- `node --check web/app.js` passed JavaScript syntax validation.
- Docker Compose YAML and GitHub Actions YAML parsed; JSON files parsed.
- `bash -n` passed all bash helper scripts.
- Static contract checks passed for Flink SQL, ClickHouse schema, Compose and web.
- `pip install -e . --no-deps --no-build-isolation` installed the local package;
  `marketpulse --help` worked.
- `marketpulse generate` created 2,325 sample wire messages (2,000 unique
  market ticks and 286 unique fills, plus 39 duplicates).
- `marketpulse reference` generated 72 market windows and 72 flow windows
  for that sample, with no invalid records.
- Immutable offline archive compressed 2,325 records into 16 partitions,
  then verified file SHA256 hashes and record counts.
- **1,142,858 unique synthetic events** processed by the Python reference
  engine in **6.489985 seconds** (approximately **176,096 unique events/sec**).
  This is *not* Kafka/Flink/ClickHouse throughput.
- The strict resume-release check correctly rejected missing distributed evidence.

- Deterministic 121,163-message replay completed with four local reference-engine
  restart checkpoints. Final market bars, signed cash flows, position inventory,
  and duplicate handling were identical to uninterrupted processing. Checkpoints
  include SHA256 integrity verification, atomic replacement and cross-aggregate
  consistency checks. This was **Python-only** and is not Flink recovery.

## Not executed or established here

- Docker-based Kafka broker / Flink SQL job / ClickHouse ingestion integration.
- Upsert Kafka/ClickHouse position-state execution against real broker messages.
- Flink checkpoint recovery during an actual worker failure.
- Distributed p95 event-to-result latency and actual Flink throughput.
- Public AWS deployment, S3 upload or a 10-million-event distributed run.
- Enterprise production availability or risk-model suitability.

The `.github/workflows/distributed-smoke.yml` workflow and the `make smoke`,
`make chaos-verify`, and `make distributed-benchmark` commands provide a
practical external runtime validation path. Any integration failures should
be fixed before the project's distributed claims appear on a public resume.

# MarketPulse — Real-Time Market Intelligence & Risk Engine

**Reproducible synthetic trading events · Kafka-compatible streaming · Apache Flink · ClickHouse · Python · REST API**

> **Implementation status:** Local Python correctness tests pass. The full
> distributed Docker/Flink/ClickHouse deployment is implemented but has **not
> been executed or benchmarked in the current environment** (Docker unavailable).
> The repository is a technical portfolio project, **not** an actual exchange
> data feed or a production trading/risk system. See [PROJECT_STATUS.md](PROJECT_STATUS.md).

MarketPulse is a modular data engineering project that simulates exchange
trades and executed portfolio fills, processes them with **event-time stream
analytics**, and exposes validated minute-window market metrics and portfolio
trading-flow alerts. The design deliberately separates the Flink implementation
from an independent fixed-point Python correctness engine, allowing the same
synthetic workload to be replayed and reconciled across implementations.

### Capabilities at a glance

| Component | Purpose |
|---|---|
| Synthetic market/fill generator | Deterministic price paths, volatility spikes, duplicates and delayed events |
| Redpanda (Kafka API) | Partitioned topics, event buffering, consumer replay |
| Apache Flink SQL | Event-time watermarks, per-ID dedup, stateful tumbling windows, invalid-event quarantine |
| ClickHouse | Kafka ingestion, materialized views, versioned portfolio positions, low-latency SQL |
| Python reference engine | Exact money/quantity mathematics and independent correctness oracle |
| FastAPI | Typed, read-only analytics endpoints and health checks |
| Web dashboard | VWAP visualization, trade-flow indicators, data-quality exceptions |
| Monitoring (optional) | Prometheus API metrics and provisioned Grafana dashboard |
| Quality/DevOps | Pytest, static contracts, Docker Compose, GitHub Actions, recovery exercise |

## System diagram

```mermaid
flowchart LR
    GEN[Seeded Python event generator] --> K[Redpanda / Kafka]
    K --> F[Apache Flink SQL]
    F --> B[Market bars topic]
    F --> P[Portfolio flow topic]
    F --> Q[Quarantine topic]
    B & P & Q --> M[ClickHouse Kafka Engine + materialized views]
    M --> C[ClickHouse analytical tables]
    C --> API[FastAPI /docs]
    API --> UI[Live analytics dashboard]
    GEN --> R[Independent Python reference engine]
    C --> V[Correctness comparator]
    R --> V
```

Detailed description: [Architecture](docs/ARCHITECTURE.md) · [Architecture
Decisions](docs/DECISIONS.md) · [Testing](docs/TESTING.md).

## 1. Quickstart — no Docker required

Requires Python 3.11+.

```bash
python -m venv .venv
source .venv/bin/activate             # Windows: .venv\\Scripts\\activate
python -m pip install -e ".[all]"
make test
make lint
make demo
make benchmark
make reference-recovery
```

This produces `artifacts/demo.jsonl`, `artifacts/demo_reference.json`, and
`artifacts/reference_benchmark.json`, and `artifacts/local_recovery_verification.json`. These are **Python-only** outcomes, not
proof that Kafka or Flink executed. `make benchmark` reports the Python
reference engine's throughput with a disclaimer.

To experiment with custom workloads:

```bash
marketpulse generate --ticks 50000 --seed 2026 --duplicate-rate 0.02 \
  --output artifacts/my_events.jsonl
marketpulse reference --input artifacts/my_events.jsonl \
  --output artifacts/my_reference.json
```

The reference engine can now persist checksum-verified, atomically replaced
checkpoints, restore deduplication/financial inventory state, and reject corrupted
or logically inconsistent checkpoint files. The **local recovery matrix** proves
identical results after four simulated restarts; it is **not** evidence of
Flink or Kafka checkpoint restoration. See
[Local Recovery & Integrity](docs/LOCAL_RECOVERY.md).

## 2. Docker-based distributed environment

Docker Engine/Desktop and Docker Compose v2 are required. Recommended:
**12–16 GB RAM**, adequate disk, and available ports 8000, 8081, 8123, 9000,
19092. Images are pinned by version but not cryptographic digest; check
upstream compatibility and security before any public deployment.

```bash
cp .env.example .env
make up
make topics
make start-flink
make sample
```

- Dashboard: **http://localhost:8000**
- API docs: **http://localhost:8000/docs**
- Apache Flink JobManager: **http://localhost:8081**
- ClickHouse HTTP: **http://localhost:8123**

The sample command produces 12,000 simulated market ticks and approximately
1,715 fills, spanning a logical time period long enough to complete several
one-minute event-time windows. The source timestamps are synthetic; the
Flink watermark is controlled by **event time**, not the wall clock.

For a **clean, independent** end-to-end verification run:

```bash
# Only on a fresh Docker stack without previously published events:
make smoke
cat artifacts/distributed_verification.json
```

The smoke test refuses mixed-run data, submits the Flink job, publishes the
same seeded events used by the Python oracle, then compares completed
ClickHouse windows against it. If it fails, inspect the workflow logs and
[Operations Runbook](docs/OPERATIONS.md); do **not** count an unsuccessful
integration test as a pass.

Shut down services without destroying data:

```bash
make down
```

`docker compose down --volumes` permanently deletes the local environment.

## 3. Financial analytics

### Market metrics

Each 60-second **event-time** window per symbol computes:

- `trade_count` — number of accepted tick events
- `total_volume` — sum of share/contract sizes
- `low_price_units` / `high_price_units`
- `notional_units = Σ(price_units × size)`
- `VWAP = notional_units / total_volume / 10,000`

The wire representation uses **integer fixed-point prices**, where `1895000`
means `189.5000`. This avoids floating-point disagreement when validating
the distributed results.

### Portfolio trading-flow signals

Each `(portfolio, symbol, minute)` window computes:

- `gross_notional_units = Σ(price_units × quantity)`
- `net_quantity = buys − sells`
- `net_cash_flow_units = cash received from sells − cash spent on buys`
- Independent unbounded `(portfolio, security)` position state tracks cumulative
  signed quantity and cash flow, served from an upsert-Kafka topic.
- A demonstration breach signal if gross notional exceeds **250,000 units**.

**Important:** Gross turnover and signed cash flow are **not** portfolio VaR,
exposure to market moves, position inventory, P&L or execution risk. Those
would require distinct position state, market quotes and risk assumptions.
This precision is intentional.

### Invalid and duplicated events

Events with null/invalid IDs, prices, quantities, sides or timestamps are
quarantined by Flink. Accepted events are deduplicated by `(topic, event_id)`.
The Python reference engine validates the same core constraints independently.
The last event-time window may remain open until a subsequent watermark.

## 4. Testing and evidence

| Proof | Command | Current state |
|---|---|---|
| Unit/property-style regression tests | `make test` | Locally executed |
| Python deterministic replay | `make demo` | Locally executable |
| Reference throughput | `make benchmark` | Locally measurable only |
| Streaming integration | `make smoke` | Requires external Docker execution |
| Flink restart exercise | `make chaos` | Implemented; must execute and reconcile |
| Kafka producer throughput | `bash scripts/benchmark_producer.sh` | Requires live broker |
| Strict resume claim gate | `python scripts/check_release.py` | Fails without distributed evidence |

See [Benchmark Methodology](docs/BENCHMARKING.md) and [Resume Evidence](docs/RESUME_EVIDENCE.md).

**Do not present the local Python benchmark as Kafka/Flink throughput.** A
credible technical portfolio explicitly distinguishes what has been measured
from what is a design objective.

## 5. Load testing and failure injection

The simulator supports `--ticks`, `--seed`, `--fill-every`, `--late-rate`,
`--duplicate-rate`, and `--pace`. The same seed and arguments recreate the
same event content.

```bash
# Publish a synthetic workload to a running clean local broker:
marketpulse publish --ticks 100000 --seed 42 --duplicate-rate 0.01

# Monitor Flink jobs:
make status

# Restart the streaming worker (only meaningful during an active load):
make chaos
```

For large Docker profiles, run producer+consumer monitoring independently.
Report broker/client acknowledged rate, Flink throughput, checkpoint health,
ClickHouse arrival counts, and source-to-target correctness separately.

The local job uses a single broker, two Flink slots per parallel task by
configuration, and a bounded test workload. **It is not highly available**.

## 6. Optional observability

```bash
make observed-up
```

- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000

The provisioned dashboard currently monitors **FastAPI HTTP metrics**, not
Flink checkpoints, Kafka lag or true event-to-result latency. We don't claim
those operational metrics without actually instrumenting them.

## 7. API examples

```bash
curl http://localhost:8000/health
curl 'http://localhost:8000/api/overview'
curl 'http://localhost:8000/api/bars?symbol=AAPL&limit=20'
curl 'http://localhost:8000/api/flows?portfolio=ALPHA&limit=20'
curl 'http://localhost:8000/api/alerts?limit=20'
curl 'http://localhost:8000/api/positions?portfolio=ALPHA'
curl 'http://localhost:8000/api/exposure?portfolio=ALPHA'
curl 'http://localhost:8000/api/quarantine?limit=20'
```

API users receive aggregated **synthetic** data. All endpoint inputs are
validated and ClickHouse queries use typed parameters.

## 8. Repository structure

```text
marketpulse-real-time-risk-engine/
├── src/marketpulse/          # Schemas, generator, reference, Kafka producer, API
├── infra/flink/sql/         # Flink stateful stream processing SQL
├── infra/clickhouse/init/   # Kafka engine, materialized views, analytical tables
├── infra/prometheus/        # Monitoring configuration
├── infra/grafana/           # Provisioned API observability dashboard
├── web/                     # Responsive browser dashboard
├── scripts/                 # Bootstrap, distributed verifier, chaos and checks
├── tests/                   # Automated local regression suite
├── docs/                    # Design, runbooks, ADRs, test and benchmark guidance
├── .github/workflows/       # Python CI + opt-in distributed smoke test
├── compose.yaml             # Local streaming infrastructure
├── Dockerfile               # Producer/API Python image
└── README.md
```

## 9. Known limitations and realistic next steps

- Full SQL+Kafka+ClickHouse compatibility is **not yet verified by a real
  Docker integration run** in the current environment.
- A five-second watermark deliberately drops events arriving after window
  finalization; a robust product needs configurable late-event policies and
  side-output auditing.
- First-seen Flink deduplication state is not bounded by a production TTL.
- At-least-once Kafka sinks plus `ReplacingMergeTree FINAL` are not end-to-end
  exactly-once guarantees.
- Source timestamps are synthetic. There is no measured distributed p95
  event-to-result latency or 1M/10M Flink throughput evidence yet.
- The flow risk-alert metric is traded notional, **not** market risk or position
  mark-to-market. Adding proper position/quote joins is an explicit extension.
- No authentication, encryption, high availability or production SLO exists.

The technical roadmap in [ROADMAP.md](docs/ROADMAP.md) prioritizes real
integration testing and measured distributed performance before adding
flashier capabilities.

## 10. Data, license and publication

All demo inputs are generated from pseudorandom seeds and are not real
customer, exchange, employer or pension-fund records. Do not feed private
company data into the repo.

- [MIT License](LICENSE)
- [Security policy](SECURITY.md)
- [Contributing](CONTRIBUTING.md)
- [GitHub publishing guide](docs/GITHUB_PUBLISH.md)
- [Presentation walkthrough](docs/DEMO.md)

**Not investment advice. This repository does not place trades.**

## 11. Optional immutable archival and AWS S3 export

To preserve the **original synthetic input** for an offline replay or
compliance-style audit exercise, generate a dataset and archive it in bounded,
compressed, SHA256-verified JSONL shards. This is an offline archive, **not** a
live transactional Iceberg table or a high-availability Kafka sink.

```bash
marketpulse generate --ticks 100000 --output artifacts/to_archive.jsonl
python -m marketpulse.archive --input artifacts/to_archive.jsonl \
  --output artifacts/immutable_archive --batch-size 10000
```

Optional S3 upload to a bucket you own (requires standard AWS credentials and
`pip install -e ".[archive]"`):

```bash
python -m marketpulse.archive --input artifacts/to_archive.jsonl \
  --output artifacts/s3_archive --s3-bucket YOUR_PRIVATE_BUCKET \
  --s3-prefix projects/marketpulse
```

Part files include stable gzip headers. The manifest records source SHA256,
per-part SHA256, counts and timestamp ranges. Access keys must never be
hardcoded or committed. This is **optional** and is not a claim of verified
AWS deployment unless the upload has actually been executed.

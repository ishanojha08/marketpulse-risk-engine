# Operational runbook

## Prerequisites

Docker Engine / Docker Desktop with Compose v2; 12–16 GB free RAM recommended,
20 GB disk for moderate tests; Python 3.11+ for the local test suite. Docker
resource limits and OS differences affect whether services start successfully.

## Day-one startup

```bash
cp .env.example .env
python -m pip install -e ".[all]"
make test
make up
make topics
make start-flink
make sample
```

Dashboard `http://localhost:8000`, Flink UI `http://localhost:8081`,
ClickHouse `http://localhost:8123`, FastAPI docs `http://localhost:8000/docs`.

To generate reference results first:

```bash
python -m marketpulse.cli reference --ticks 12000 --output artifacts/reference.json
```

## Symptom: dashboard stays empty

1. Check source topics with `docker compose exec redpanda rpk topic list`.
2. Check Flink UI for a RUNNING job and a nonzero record input rate.
3. Remember: a 60-second event-time window emits only after watermark advancement.
4. Check ClickHouse Kafka-engine ingestion tables and server logs.
5. Inspect the dashboard API: `curl http://localhost:8000/api/overview`.
6. Run `python scripts/verify_distributed.py --ticks 12000` in an isolated run.

## Symptom: Flink SQL job crashes

Run `docker compose logs --tail=200 flink-jobmanager flink-taskmanager`.
Inspect the SQL client output, connector JAR presence, insufficient memory,
source-topic existence and Flink REST job failure details. Do not repeatedly
submit the SQL file; that would create duplicate jobs reading the same topics.

## Symptom: ClickHouse reports duplicate windows

The Kafka sink can replay records. Use `SELECT ... FROM market_bars FINAL`
and `portfolio_flow FINAL`. If the *values* disagree with the independent
reference engine, treat it as a correctness failure rather than ignoring it.

## Recovery exercise

1. Publish a reproducible input profile to clean topics.
2. Confirm a Flink checkpoint has succeeded.
3. Run `make chaos` during active processing, not after everything finishes.
4. Observe Flink job recovery and Kafka lag.
5. Verify ClickHouse rows against the reference results.
6. Save logs, job ID, checkpoint ID, and measurements.

`make chaos` only restarts a worker and checks that a job is running again;
this alone is not evidence of exactly-once or correct state recovery.

## Shutdown and data retention

`make down` preserves Docker volumes. Data remains until explicitly removed.
`docker compose down -v` permanently destroys local broker/ClickHouse/Flink
volumes; only run it when a fresh run is genuinely intended.

## Prometheus/Grafana

`make observed-up` starts the optional observability profile. Grafana uses
provisioned Prometheus dashboards. Current instrumentation covers **API HTTP
metrics**, not Kafka end-to-end lag or Flink state/checkpoint metrics. Those
require additional reporter configuration and are not falsely claimed here.

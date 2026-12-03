# Benchmark methodology

A large event count alone does not establish throughput or low latency.

## Levels of evidence

| Level | How to run | What it measures | What it does not measure |
|---|---|---|---|
| A. Python reference | `make benchmark` | Generated ticks and fills validated/aggregated per second in one Python process | Kafka, Flink, ClickHouse or end-to-end latency |
| B. Kafka producer | `make benchmark-producer` or `scripts/benchmark_producer.sh` | Producer delivery acknowledgments per second | Consumer progress, window correctness, Flink rate |
| C. Distributed smoke | `make smoke` | Verified completed Flink/ClickHouse windows vs Python oracle | Sustained throughput, availability, fault recovery |
| D. Distributed load | Controlled producer run + Flink/ClickHouse metrics + integrity check | The actual distributed capacity of this host | Cloud scale without deployment |

## Reproducibility

Record: Git SHA, image tags, CPU count, memory, OS, Docker Engine version,
number of Kafka partitions, parallelism, checkpoint interval, event-time profile,
run duration, warmup, run start/end timestamp, errors, consumer lag, input/output
counts, source-to-target accuracy and query latency.

**Producer acknowledgment rate is not Flink throughput.** Likewise the
reference generator's `ingest_time_ms` is synthetic; it MUST NOT be used
as a measured p95 network or processing latency.

## Suggested load profiles

- Unit/local: 10k ticks, ~1.4k fills.
- Integration: 12k ticks with bounded event-time disorder and duplicates.
- Medium: 100k to 1M ticks; record elapsed time and reconciliation integrity.
- Stress: 10M+ synthetic ticks and fills only on suitable infrastructure;
  avoid GitHub-hosted runners for 10M-event testing.

## True end-to-end latency plan

Future work: stamp `producer_sent_at_ms` at actual Kafka publish time, preserve
it through Flink output, stamp sink arrival timestamp when stored, and compute
p50/p95/p99 wall-clock latency using a synchronized clock. Current synthetic
`ingest_time_ms` is a logical simulation time and unsuitable for this purpose.

## Performance comparisons

If optimizing Flink, compare identical workloads under two explicitly specified
configurations (partition counts, checkpointing, parallelism, source rates),
repeat at least three trials, and report median plus variance, not a single
cherry-picked measurement. Profile CPU, GC, checkpoint duration and Kafka lag.

Do not quote gains before those comparisons have actually run.

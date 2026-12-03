# Resume evidence and release gates

## Suitable only after implemented AND verified

Future target bullets (not yet approved):

- "Engineered Kafka/Flink event-time processing of **[N] verified events**
  across partitioned topics, computing VWAP, volume and portfolio flow signals
  at **[measured throughput]** while enforcing deduplication and validation."
- "Demonstrated checkpoint recovery under controlled worker failures,
  verified source-to-ClickHouse correctness, and achieved **[measured p95
  end-to-end latency]** across **[hardware profile]**."

## Safe to claim today from the Python local checks

- Designed a Kafka/Flink SQL streaming analytics prototype integrating
  generated tick/fill events, minute-window market metrics, trading-flow
  signals, and ClickHouse/FastAPI analytical serving.
- Implemented a deterministic Python correctness oracle with event-ID
  deduplication, validation, signed cash-flow calculations and automated tests.

Do not imply that Docker/Flink/ClickHouse integration executed locally if it
wasn't possible. See PROJECT_STATUS.md and artifacts/reference_benchmark.json.

## Release gates

- The independent distributed comparator must pass on isolated data.
- A checkpoint/restart exercise must capture Flink job metrics and correctly
  reconciled results after worker failure.
- Sustained throughput and end-to-end latency must be measured through the
  **actual** broker/Flink/ClickHouse path.
- Repeat the benchmark and attach resource/environment details.
- Do not infer operational reliability from code presence alone.

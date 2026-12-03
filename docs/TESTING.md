# Correctness and testing

## Test tiers

| Tier | Command | What it establishes |
|---|---|---|
| Unit | `make test` | Generator, fixed point, validation, dedup, VWAP, flow arithmetic, API request boundaries |
| Local smoke | `make demo` | End-to-end deterministic file replay through the Python reference engine |
| Reference benchmark | `make benchmark` | Python events/sec only, not Flink throughput |
| Distributed smoke | `make smoke` | Requires Docker; compares completed ClickHouse windows with Python oracle |
| Recovery exercise | `make chaos` + comparison | Only meaningful with checkpoint/restart evidence and post-failure verification |

## Invariants

- Duplicate `(source topic, event_id)` must contribute at most once.
- Prices and sizes must be positive for accepted events.
- A BUY reduces cash and increases position quantity; a SELL does the reverse.
- `abs(net_cash_flow_units) <= gross_notional_units` for any group.
- Market VWAP is computed as a rational notional/volume ratio.
- The same event set in arbitrary arrival order produces identical finite-
  dataset window totals, provided events are not dropped as too-late.
- Replayed windows must not be double-counted by the ClickHouse `FINAL` layer.
- Alert threshold is strictly `>` rather than `>=`.

## Distributed smoke evidence

`python scripts/verify_distributed.py` independently regenerates the events
from the seed and compares *all fully closed windows* on identifiers, counts,
volumes, notional, signs, minimum/maximum prices, and risk alerts.

A smoke pass is only valid from an isolated clean broker and ClickHouse
instance, not a mixture of several runs. It is not proof of a 10M-event run,
fault tolerance, or production p95 latency.

## Known test gaps (open)

- Flink SQL planner/runtime cannot be executed in this environment without
  Docker. Verify the SQL and connector JAR on a Docker-capable host.
- A checkpoint restore test must capture the Flink job ID, successful
  checkpoints, restart events and post-restart reference reconciliation.
- Long-running dedup state needs bounded retention/compaction.
- No broker-wide failure or multi-AZ failure has been simulated.
- Production security and TLS are not part of this local demo.

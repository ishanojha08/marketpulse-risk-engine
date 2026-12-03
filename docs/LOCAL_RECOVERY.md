# Local recovery correctness & integrity — implemented and tested

This module deliberately validates **only the independent Python reference**.
It is separate from Flink distributed checkpoints. No inference about exactly-once
Kafka delivery or persistent Flink state can be made from these tests.

## What is checkpointed

`src/marketpulse/recovery.py` stores: accepted event keys for deduplication,
minute market-bar accumulators, per-minute signed portfolio flow, cumulative
portfolio-security positions, event rejection diagnostics, counters and the
configured gross-trading-flow threshold.

The file has a versioned JSON envelope, canonical SHA256 over the payload and
an atomic same-directory file replacement. Restore rejects truncated files,
checksum errors, duplicate internal keys and contradictory financial state.
The digest catches accidental corruption, **not** an attacker with write access
who can recompute hashes. This checkpoint is local state, not a secure ledger.

## Reproduce the recovery matrix

```bash
python -m pip install -e '.[all]'
make reference-recovery
cat artifacts/local_recovery_verification.json
```

The matrix generates synthetic ticks and fills with duplicates and delayed
events, then checkpoints and restores the reference engine at 15%, 45%, 70%
and 90% of the generated messages. It compares the complete restored result
against an uninterrupted execution, including financial totals and inventory.
The matrix is deterministic for a given seed and tick count.

Run adversarial tests:

```bash
python -m pytest -q tests/test_recovery.py
```

The tests cover empty snapshots, partial-window state, accepted-event dedup
state, quarantine preservation, truncated JSON, checksum mismatch, tampering
with rehashed state, multiple restart points and atomic replacement.

## Limitations and production considerations

- JSON state includes a full exact event-ID set: memory and checkpoint size
grow linearly with unique events. This is suitable for deterministic tests,
not an unlimited production stream. A distributed design needs bounded/TTL
state and carefully specified replay horizons.
- The local recovery matrix does not simulate Kafka offset commits, network
partitions, Flink taskmanager failure, or ClickHouse transaction semantics.
- The original `[scripts/chaos_verification.sh](../scripts/chaos_verification.sh)`
remains the **separate** real-distributed checkpoint requirement.
- SHA256 is integrity detection, not authenticity or signature verification.

#!/usr/bin/env python3
"""Reproducible *local* crash/restart matrix, not Flink failure recovery.

Checks full state equivalence after one or more simulated abrupt process restarts
at deterministic event offsets. Persisted checkpoints include deduplication keys,
financial inventory and partial market windows.
"""
from __future__ import annotations
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
import tempfile
from marketpulse.generator import Workload, generate_events
from marketpulse.reference import ReferenceEngine
from marketpulse.recovery import save_checkpoint, load_checkpoint


def run(ticks: int, seed: int, output: str) -> dict:
    if ticks < 100 or ticks > 1_000_000:
        raise ValueError('ticks must be between 100 and 1,000,000 for this in-memory recovery test')
    events = list(generate_events(Workload(ticks=ticks, seed=seed,
                        duplicate_probability=.06, late_probability=.04)))
    uninterrupted = ReferenceEngine().consume(events).snapshot()
    n = len(events)
    cutoff = [int(n * f) for f in (.15, .45, .7, .9)]
    engine = ReferenceEngine()
    restarts = []
    with tempfile.TemporaryDirectory(prefix='marketpulse-recovery-') as temp:
        offset = 0
        for point in cutoff:
            engine.consume(events[offset:point])
            checkpoint = Path(temp) / 'state.json'
            info = save_checkpoint(engine, checkpoint)
            engine = load_checkpoint(checkpoint)
            offset = point
            restarts.append({'after_events': point, 'sha256': info['sha256']})
        engine.consume(events[offset:])
    restored = engine.snapshot()
    passed = restored == uninterrupted
    report = {
        'kind': 'local_python_reference_checkpoint_restart_matrix',
        'passed': passed,
        'ticks_generated': ticks, 'wire_events': len(events),
        'accepted_events': (restored['stats']['accepted_ticks'] + restored['stats']['accepted_fills']),
        'duplicate_events': restored['stats']['duplicates'],
        'restarts': restarts,
        'checked': ['exact market bars', 'exact portfolio flows',
                    'exact portfolio positions', 'dedup state', 'invalid-event counts'],
        'recorded_at_utc': datetime.now(timezone.utc).isoformat(),
        'limits': 'Python reference-process simulation only: NOT Flink/Kafka checkpoint recovery',
    }
    target = Path(output)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(report, indent=2)+'\n', encoding='utf-8')
    print(json.dumps(report, indent=2))
    return report


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--ticks', type=int, default=25_000)
    p.add_argument('--seed', type=int, default=42)
    p.add_argument('--output', default='artifacts/local_recovery_verification.json')
    args = p.parse_args()
    raise SystemExit(0 if run(args.ticks, args.seed, args.output)['passed'] else 1)

if __name__ == '__main__':
    main()

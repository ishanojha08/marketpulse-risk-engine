"""Reproducible Python reference benchmarking; NOT Kafka/Flink measurements."""
from __future__ import annotations
import json
import platform
import time
from pathlib import Path
from .generator import Workload, generate_events
from .reference import ReferenceEngine


def benchmark_reference(ticks: int = 100_000, seed: int = 42,
                        out: str | Path | None = None) -> dict:
    workload = Workload(ticks=ticks, seed=seed, duplicate_probability=0.003)
    started = time.perf_counter()
    engine = ReferenceEngine().consume(generate_events(workload))
    seconds = time.perf_counter() - started
    snap = engine.snapshot()
    result = {
        "kind": "python_reference_only",
        "configuration": {"ticks": ticks, "seed": seed, "fill_every": workload.fill_every},
        "processed_unique_events": engine.stats["accepted_ticks"] + engine.stats["accepted_fills"],
        "duplicate_events": engine.stats["duplicates"],
        "invalid_events": engine.stats["invalid"],
        "bar_windows": len(snap["market_bars"]), "flow_windows": len(snap["portfolio_flow"]),
        "duration_seconds": round(seconds, 6),
        "unique_events_per_second": round((engine.stats["accepted_ticks"] + engine.stats["accepted_fills"])/seconds, 2),
        "python": platform.python_version(),
        "disclaimer": "Not a distributed Kafka/Flink throughput or p95-latency measurement."
    }
    if out:
        path = Path(out); path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(result, indent=2) + "\n")
    return result

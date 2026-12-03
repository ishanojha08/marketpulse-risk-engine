"""Kafka-compatible producer and deterministic offline export."""
from __future__ import annotations
import json
import os
import time
from pathlib import Path
from typing import Iterable, Any
from .domain import TOPICS


def save_jsonl(records: Iterable[dict[str, Any]], path: str | Path) -> dict[str, int]:
    counts = {"tick": 0, "fill": 0}
    output = Path(path)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf8") as f:
        for event in records:
            counts[event["type"]] += 1
            f.write(json.dumps(event, separators=(",", ":"), sort_keys=True) + "\n")
    return counts


def read_jsonl(path: str | Path):
    with Path(path).open(encoding="utf8") as f:
        for line_no, line in enumerate(f, 1):
            if line.strip():
                try:
                    value = json.loads(line)
                except ValueError as exc:
                    raise ValueError(f"invalid JSON at line {line_no}") from exc
                if not isinstance(value, dict):
                    raise ValueError(f"expected object at line {line_no}")
                yield value


def publish(records: Iterable[dict[str, Any]], *, broker: str | None = None,
            report_every: int = 10_000, pace_per_second: float = 0) -> dict[str, Any]:
    try:
        from confluent_kafka import Producer
    except ImportError as exc:
        raise RuntimeError('Install Kafka support: pip install -e ".[producer]"') from exc
    address = broker or os.getenv("MARKETPULSE_BROKER", "localhost:19092")
    producer = Producer({"bootstrap.servers": address, "compression.type": "lz4",
                         "linger.ms": 10, "batch.num.messages": 10000,
                         "enable.idempotence": True, "acks": "all"})
    counts = {"tick": 0, "fill": 0}
    errors: list[str] = []
    started = time.perf_counter()

    def delivery(err, msg):
        if err is not None:
            errors.append(str(err))

    for record in records:
        kind = record["type"]
        if kind not in counts:
            raise ValueError(f"unsupported kind: {kind}")
        counts[kind] += 1
        # Kafka key by symbol keeps all events for a symbol on one partition.
        # Partitioning does not imply global event-time order across topics.
        key = str(record["symbol"])
        payload = json.dumps(record, separators=(",", ":")).encode("utf8")
        while True:
            try:
                producer.produce(TOPICS[kind], value=payload, key=key, on_delivery=delivery)
                break
            except BufferError:
                producer.poll(0.2)
        producer.poll(0)
        if report_every and sum(counts.values()) % report_every == 0:
            producer.flush(10)
            if errors:
                raise RuntimeError(f"Kafka delivery failed: {errors[:3]}")
        if pace_per_second > 0:
            expected = sum(counts.values()) / pace_per_second
            ahead = expected - (time.perf_counter() - started)
            if ahead > 0:
                time.sleep(ahead)
    unsent = producer.flush(120)
    if unsent or errors:
        raise RuntimeError(f"Kafka delivery failed: unsent={unsent}, errors={errors[:5]}")
    seconds = time.perf_counter() - started
    return {"broker": address, "counts": counts, "published": sum(counts.values()),
            "seconds": round(seconds, 6), "events_per_second": round(sum(counts.values())/seconds, 2),
            "note": "This measures producer acknowledgments, not Flink throughput."}

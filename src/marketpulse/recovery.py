"""Durable local-reference checkpoints with checksums and atomic replacement.

These checkpoints demonstrate correctness of a Python reference processor under
restart. They are NOT Flink savepoints or proof of distributed recovery.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import asdict
from hashlib import sha256
import json
import os
from pathlib import Path
import tempfile
from typing import Any

from .reference import ReferenceEngine, MarketBucket, FlowBucket

CHECKPOINT_FORMAT = "marketpulse-python-reference-checkpoint"
CHECKPOINT_VERSION = 1


class CheckpointError(ValueError):
    """Invalid, incomplete or corrupted checkpoint."""


def _canonical(data: Any) -> bytes:
    return json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                      allow_nan=False).encode("utf-8")


def _payload(engine: ReferenceEngine) -> dict[str, Any]:
    return {
        "risk_limit_units": engine.risk_limit_units,
        "seen": [[kind, event_id] for kind, event_id in sorted(engine.seen)],
        "bars": [dict(symbol=symbol, start_ms=start, **asdict(bucket))
                 for (symbol, start), bucket in sorted(engine.bars.items())],
        "flows": [dict(portfolio_id=portfolio, symbol=symbol, start_ms=start,
                       **asdict(bucket))
                  for (portfolio, symbol, start), bucket in sorted(engine.flows.items())],
        "positions": [dict(portfolio_id=portfolio, symbol=symbol, **asdict(bucket))
                      for (portfolio, symbol), bucket in sorted(engine.positions.items())],
        "quarantine": list(engine.quarantine),
        "stats": dict(engine.stats),
    }


def save_checkpoint(engine: ReferenceEngine, path: str | Path) -> dict[str, Any]:
    """Atomically replace a checkpoint, never exposing partially-written JSON."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    payload = _payload(engine)
    checksum = sha256(_canonical(payload)).hexdigest()
    envelope = {"format": CHECKPOINT_FORMAT, "version": CHECKPOINT_VERSION,
                "sha256": checksum, "payload": payload}
    temp: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=target.parent,
                                         prefix=".marketpulse-checkpoint-", suffix=".tmp",
                                         delete=False) as handle:
            temp = Path(handle.name)
            json.dump(envelope, handle, sort_keys=True, separators=(",", ":"))
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp, target)
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)
    return {"file": str(target), "sha256": checksum,
            "accepted_events": payload["stats"]["accepted_ticks"] + payload["stats"]["accepted_fills"]}


def _nonnegative_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise CheckpointError(f"{name} must be a nonnegative integer")
    return value


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 128:
        raise CheckpointError(f"{name} must be nonempty text <= 128 characters")
    return value


def load_checkpoint(path: str | Path) -> ReferenceEngine:
    """Restore checked state and reject invalid or logically inconsistent data."""
    try:
        envelope = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(envelope, dict):
            raise CheckpointError("checkpoint must be a JSON object")
        if envelope.get("format") != CHECKPOINT_FORMAT or envelope.get("version") != CHECKPOINT_VERSION:
            raise CheckpointError("unsupported checkpoint format/version")
        payload = envelope["payload"]
        if not isinstance(payload, dict):
            raise CheckpointError("invalid checkpoint payload")
        if sha256(_canonical(payload)).hexdigest() != envelope.get("sha256"):
            raise CheckpointError("checkpoint checksum mismatch")
        limit = _nonnegative_int(payload["risk_limit_units"], "risk_limit_units")
        if limit == 0:
            raise CheckpointError("risk limit must be positive")
        engine = ReferenceEngine()
        engine.risk_limit_units = limit
        engine.seen = set()
        for item in payload["seen"]:
            if not isinstance(item, list) or len(item) != 2:
                raise CheckpointError("invalid seen key")
            kind, event_id = item
            if kind not in ("tick", "fill"):
                raise CheckpointError("invalid event type in seen")
            key = (kind, _text(event_id, "event_id"))
            if key in engine.seen:
                raise CheckpointError("duplicate seen event key")
            engine.seen.add(key)
        engine.bars = defaultdict(MarketBucket)
        for row in payload["bars"]:
            symbol = _text(row["symbol"], "symbol")
            start = _nonnegative_int(row["start_ms"], "start_ms")
            if start % 60_000 != 0:
                raise CheckpointError("bar start not minute-aligned")
            key = symbol, start
            if key in engine.bars:
                raise CheckpointError("duplicate bar key")
            engine.bars[key] = MarketBucket(**{
                k: _nonnegative_int(row[k], k) for k in
                ("count", "volume", "notional_units", "low_price_units", "high_price_units")})
        engine.flows = defaultdict(FlowBucket)
        for row in payload["flows"]:
            portfolio = _text(row["portfolio_id"], "portfolio_id")
            symbol = _text(row["symbol"], "symbol")
            start = _nonnegative_int(row["start_ms"], "start_ms")
            if start % 60_000 != 0:
                raise CheckpointError("flow start not minute-aligned")
            key = portfolio, symbol, start
            if key in engine.flows:
                raise CheckpointError("duplicate flow key")
            engine.flows[key] = FlowBucket(**{
                k: (_nonnegative_int(row[k], k) if k in ("fill_count", "gross_notional_units")
                    else _signed_int(row[k], k)) for k in
                ("fill_count", "gross_notional_units", "net_cash_flow_units", "net_quantity")})
        engine.positions = defaultdict(FlowBucket)
        for row in payload["positions"]:
            portfolio = _text(row["portfolio_id"], "portfolio_id")
            symbol = _text(row["symbol"], "symbol")
            key = portfolio, symbol
            if key in engine.positions:
                raise CheckpointError("duplicate position key")
            engine.positions[key] = FlowBucket(**{
                k: (_nonnegative_int(row[k], k) if k in ("fill_count", "gross_notional_units")
                    else _signed_int(row[k], k)) for k in
                ("fill_count", "gross_notional_units", "net_cash_flow_units", "net_quantity")})
        if not isinstance(payload["quarantine"], list):
            raise CheckpointError("invalid quarantine")
        engine.quarantine = payload["quarantine"]
        stats = payload["stats"]
        engine.stats = {key: _nonnegative_int(stats[key], key) for key in
                        ("accepted_ticks", "accepted_fills", "duplicates", "invalid")}
        _assert_invariants(engine)
        return engine
    except (OSError, UnicodeError, json.JSONDecodeError, KeyError, TypeError,
            ValueError, OverflowError) as exc:
        if isinstance(exc, CheckpointError):
            raise
        raise CheckpointError(f"invalid checkpoint: {exc}") from exc


def _signed_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise CheckpointError(f"{name} must be an integer")
    return value


def _assert_invariants(engine: ReferenceEngine) -> None:
    """Independent cross-aggregate invariants catch tampering with a recomputed hash."""
    if sum(x.count for x in engine.bars.values()) != engine.stats["accepted_ticks"]:
        raise CheckpointError("bar event counts inconsistent")
    if sum(x.fill_count for x in engine.flows.values()) != engine.stats["accepted_fills"]:
        raise CheckpointError("flow event counts inconsistent")
    if len(engine.quarantine) != engine.stats["invalid"]:
        raise CheckpointError("quarantine count inconsistent")
    if len(engine.seen) != engine.stats["accepted_ticks"] + engine.stats["accepted_fills"]:
        raise CheckpointError("seen count inconsistent")
    by_position: dict[tuple[str, str], FlowBucket] = defaultdict(FlowBucket)
    for (portfolio, symbol, _), bucket in engine.flows.items():
        if bucket.fill_count == 0 or bucket.gross_notional_units < abs(bucket.net_cash_flow_units):
            raise CheckpointError("invalid flow financial invariants")
        dest = by_position[(portfolio, symbol)]
        dest.fill_count += bucket.fill_count
        dest.gross_notional_units += bucket.gross_notional_units
        dest.net_cash_flow_units += bucket.net_cash_flow_units
        dest.net_quantity += bucket.net_quantity
    if dict(by_position) != dict(engine.positions):
        raise CheckpointError("flow-to-position reconciliation failed")
    for bucket in engine.bars.values():
        if (bucket.count <= 0 or bucket.volume <= 0 or
                bucket.low_price_units <= 0 or bucket.low_price_units > bucket.high_price_units or
                not bucket.low_price_units * bucket.volume <= bucket.notional_units <=
                bucket.high_price_units * bucket.volume):
            raise CheckpointError("invalid market bar financial invariants")

"""Canonical wire contracts and exact fixed-point arithmetic.

All money is integral 1/10,000 currency units on the wire. This avoids float drift
in CDC/replay and ClickHouse reconciliation. No real trading or investment advice.
"""
from __future__ import annotations
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP
from typing import Any, Literal

SCALE = 10_000
PRICE_TICK = Decimal("0.0001")
TOPICS = {
    "tick": "market.ticks", "fill": "portfolio.fills",
    "bar": "market.bars", "flow": "portfolio.flow", "quarantine": "market.quarantine",
}

class InvalidEvent(ValueError):
    pass


def money_units(value: str | float | int | Decimal) -> int:
    d = Decimal(str(value))
    if not d.is_finite() or d < 0:
        raise InvalidEvent("price must be nonnegative and finite")
    return int((d * SCALE).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def money_str(units: int) -> str:
    return f"{Decimal(units) / SCALE:.4f}"


def _text(d: dict[str, Any], field: str) -> str:
    val = d.get(field)
    if not isinstance(val, str) or not val or len(val) > 128:
        raise InvalidEvent(f"{field} must be nonempty text <=128 chars")
    return val


def _int(d: dict[str, Any], field: str, *, positive: bool = True) -> int:
    val = d.get(field)
    if isinstance(val, bool) or not isinstance(val, int):
        raise InvalidEvent(f"{field} must be an integer")
    if (positive and val <= 0) or (not positive and val < 0):
        raise InvalidEvent(f"{field} must be {'positive' if positive else 'nonnegative'}")
    return val


@dataclass(frozen=True, slots=True)
class Tick:
    event_id: str
    symbol: str
    event_time_ms: int
    ingest_time_ms: int
    price_units: int
    size: int

    @classmethod
    def parse(cls, raw: dict[str, Any]) -> "Tick":
        kind = raw.get("type", "tick")
        if kind != "tick":
            raise InvalidEvent("wrong type for tick")
        price = _int(raw, "price_units")
        return cls(_text(raw, "event_id"), _text(raw, "symbol"),
                   _int(raw, "event_time_ms"), _int(raw, "ingest_time_ms"),
                   price, _int(raw, "size"))

    def wire(self) -> dict[str, Any]:
        return {"type": "tick", "event_id": self.event_id, "symbol": self.symbol,
                "event_time_ms": self.event_time_ms, "ingest_time_ms": self.ingest_time_ms,
                "price_units": self.price_units, "size": self.size}


@dataclass(frozen=True, slots=True)
class Fill:
    event_id: str
    portfolio_id: str
    symbol: str
    side: Literal["BUY", "SELL"]
    event_time_ms: int
    ingest_time_ms: int
    price_units: int
    quantity: int

    @classmethod
    def parse(cls, raw: dict[str, Any]) -> "Fill":
        if raw.get("type", "fill") != "fill":
            raise InvalidEvent("wrong type for fill")
        side = _text(raw, "side")
        if side not in ("BUY", "SELL"):
            raise InvalidEvent("side must be BUY or SELL")
        return cls(_text(raw, "event_id"), _text(raw, "portfolio_id"),
                   _text(raw, "symbol"), side, _int(raw, "event_time_ms"),
                   _int(raw, "ingest_time_ms"), _int(raw, "price_units"),
                   _int(raw, "quantity"))

    def wire(self) -> dict[str, Any]:
        return {"type": "fill", "event_id": self.event_id,
                "portfolio_id": self.portfolio_id, "symbol": self.symbol, "side": self.side,
                "event_time_ms": self.event_time_ms, "ingest_time_ms": self.ingest_time_ms,
                "price_units": self.price_units, "quantity": self.quantity}


def parse_event(record: dict[str, Any]) -> Tick | Fill:
    if not isinstance(record, dict):
        raise InvalidEvent("event must be an object")
    if record.get("type") == "tick":
        return Tick.parse(record)
    if record.get("type") == "fill":
        return Fill.parse(record)
    raise InvalidEvent("event type must be tick or fill")

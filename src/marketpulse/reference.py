"""Exact, deterministic Python reference for Kafka/Flink result verification.

Reference aggregates all accepted events by EVENT TIME, not arrival time.
It purposely has a finite dataset view and does not claim Flink-equivalent
watermark/recovery semantics; integration tests must verify those independently.
"""
from __future__ import annotations
from collections import defaultdict
from dataclasses import dataclass
from typing import Any, Iterable
from .domain import Fill, Tick, InvalidEvent, parse_event

MINUTE_MS = 60_000

@dataclass
class MarketBucket:
    count: int = 0
    volume: int = 0
    notional_units: int = 0
    low_price_units: int = 2**63 - 1
    high_price_units: int = 0

    def record(self, tick: Tick) -> None:
        self.count += 1
        self.volume += tick.size
        self.notional_units += tick.size * tick.price_units
        self.low_price_units = min(self.low_price_units, tick.price_units)
        self.high_price_units = max(self.high_price_units, tick.price_units)

    def wire(self, symbol: str, start_ms: int) -> dict[str, Any]:
        return {"symbol": symbol, "window_start_ms": start_ms,
                "window_end_ms": start_ms + MINUTE_MS, "trade_count": self.count,
                "total_volume": self.volume, "notional_units": self.notional_units,
                "low_price_units": self.low_price_units, "high_price_units": self.high_price_units,
                # Exact rational form avoids client-side rounding disagreements.
                "vwap_numerator": self.notional_units, "vwap_denominator": self.volume}

@dataclass
class FlowBucket:
    fill_count: int = 0
    gross_notional_units: int = 0
    net_cash_flow_units: int = 0
    net_quantity: int = 0

    def record(self, fill: Fill) -> None:
        self.fill_count += 1
        notional = fill.price_units * fill.quantity
        self.gross_notional_units += notional
        # BUY consumes cash and increases security quantity.
        sign = 1 if fill.side == "BUY" else -1
        self.net_quantity += sign * fill.quantity
        self.net_cash_flow_units -= sign * notional

    def wire(self, portfolio_id: str, symbol: str, start_ms: int,
             limit_units: int) -> dict[str, Any]:
        return {"portfolio_id": portfolio_id, "symbol": symbol,
                "window_start_ms": start_ms, "window_end_ms": start_ms + MINUTE_MS,
                "fill_count": self.fill_count, "gross_notional_units": self.gross_notional_units,
                "net_cash_flow_units": self.net_cash_flow_units,
                "net_quantity": self.net_quantity,
                "limit_breached": self.gross_notional_units > limit_units}

class ReferenceEngine:
    def __init__(self, risk_limit_currency: int = 250_000):
        if risk_limit_currency <= 0:
            raise ValueError("risk limit must be positive")
        self.risk_limit_units = risk_limit_currency * 10_000
        self.seen: set[tuple[str, str]] = set()
        self.bars: dict[tuple[str, int], MarketBucket] = defaultdict(MarketBucket)
        self.flows: dict[tuple[str, str, int], FlowBucket] = defaultdict(FlowBucket)
        self.positions: dict[tuple[str, str], FlowBucket] = defaultdict(FlowBucket)
        self.quarantine: list[dict[str, str]] = []
        self.stats = {"accepted_ticks": 0, "accepted_fills": 0,
                      "duplicates": 0, "invalid": 0}

    def process(self, record: dict[str, Any]) -> bool:
        try:
            event = parse_event(record)
        except (InvalidEvent, KeyError, TypeError, ValueError) as exc:
            self.stats["invalid"] += 1
            self.quarantine.append({"event_id": str(record.get("event_id", ""))
                                    if isinstance(record, dict) else "", "reason": str(exc)})
            return False
        event_key = ("tick" if isinstance(event, Tick) else "fill", event.event_id)
        if event_key in self.seen:
            self.stats["duplicates"] += 1
            return False
        self.seen.add(event_key)
        window = (event.event_time_ms // MINUTE_MS) * MINUTE_MS
        if isinstance(event, Tick):
            self.bars[(event.symbol, window)].record(event)
            self.stats["accepted_ticks"] += 1
        else:
            self.flows[(event.portfolio_id, event.symbol, window)].record(event)
            self.positions[(event.portfolio_id, event.symbol)].record(event)
            self.stats["accepted_fills"] += 1
        return True

    def consume(self, events: Iterable[dict[str, Any]]) -> "ReferenceEngine":
        for e in events:
            self.process(e)
        return self

    def snapshot(self) -> dict[str, Any]:
        bars = [bucket.wire(symbol, start) for (symbol, start), bucket in sorted(self.bars.items())]
        flows = [bucket.wire(portfolio, symbol, start, self.risk_limit_units)
                 for (portfolio, symbol, start), bucket in sorted(self.flows.items())]
        positions = [{"portfolio_id": portfolio, "symbol": symbol,
                      "net_quantity": bucket.net_quantity,
                      "cumulative_net_cash_flow_units": bucket.net_cash_flow_units,
                      "fill_count": bucket.fill_count}
                     for (portfolio, symbol), bucket in sorted(self.positions.items())]
        return {"stats": dict(self.stats), "market_bars": bars,
                "portfolio_flow": flows, "portfolio_positions": positions,
                "risk_alerts": [x for x in flows if x["limit_breached"]],
                "quarantine": list(self.quarantine)}

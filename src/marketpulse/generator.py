"""Deterministic synthetic market generator with multiple volatility regimes.

It deliberately does not pretend to reproduce authentic exchange microstructure.
Events can be fed to Kafka or processed offline with exactly the same generator.
"""
from __future__ import annotations
from dataclasses import dataclass
import random
from collections.abc import Iterator
from .domain import Tick, Fill

DEFAULT_SYMBOLS = ("AAPL", "MSFT", "NVDA", "JPM", "SPY", "QQQ", "AMZN", "META")
DEFAULT_PORTFOLIOS = ("ALPHA", "BALANCED", "GROWTH", "INCOME")
BASE_UNITS = (189_5000, 421_2000, 118_7000, 207_3500, 514_6000, 447_8000, 201_9000, 583_2000)
# This data is synthetic: names of actual tickers do not imply actual quoted prices.

@dataclass(frozen=True)
class Workload:
    seed: int = 42
    ticks: int = 10_000
    fill_every: int = 7
    step_ms: int = 250
    start_time_ms: int = 1_798_000_000_000
    # A few events arrive behind event time, but remain within a bounded watermark.
    late_probability: float = 0.01
    late_ms: int = 3_000
    duplicate_probability: float = 0.0
    spike_probability: float = 0.001

    def validate(self) -> None:
        if self.ticks < 1 or self.fill_every < 1 or self.step_ms < 1 or self.start_time_ms < 1:
            raise ValueError("ticks/fill_every/step_ms/start_time_ms must be positive")
        for value in (self.late_probability, self.duplicate_probability, self.spike_probability):
            if not 0 <= value <= 1:
                raise ValueError("probabilities must be between zero and one")
        if self.late_ms < 0:
            raise ValueError("late_ms must be nonnegative")


def generate_events(workload: Workload) -> Iterator[dict]:
    """Yield canonical wire events in stable iteration order for a given seed.

    Duplicates are exact repeats of an already yielded event. This is intentional
    so consumers can test deduplication by event_id.
    """
    workload.validate()
    rng = random.Random(workload.seed)
    prices = list(BASE_UNITS)
    for i in range(workload.ticks):
        s = i % len(DEFAULT_SYMBOLS)
        # Random-walk in integer 1/10,000 units with occasional volatility spike.
        delta = rng.randint(-2100, 2100)
        if rng.random() < workload.spike_probability:
            delta *= 30
        prices[s] = max(100, prices[s] + delta)
        event_ts = workload.start_time_ms + i * workload.step_ms
        if rng.random() < workload.late_probability:
            event_ts = max(1, event_ts - workload.late_ms)
        tick = Tick(f"tick-{workload.seed}-{i}", DEFAULT_SYMBOLS[s], event_ts,
                    workload.start_time_ms + i * workload.step_ms + 100,
                    prices[s], rng.randint(1, 700)).wire()
        yield tick
        if rng.random() < workload.duplicate_probability:
            yield dict(tick)
        if i % workload.fill_every == 0:
            fill = Fill(f"fill-{workload.seed}-{i}",
                        DEFAULT_PORTFOLIOS[(i // workload.fill_every) % len(DEFAULT_PORTFOLIOS)],
                        DEFAULT_SYMBOLS[s], rng.choice(("BUY", "SELL")),
                        event_ts, workload.start_time_ms + i * workload.step_ms + 150,
                        prices[s], rng.randint(1, 1100)).wire()
            yield fill
            if rng.random() < workload.duplicate_probability:
                yield dict(fill)

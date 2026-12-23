"""A fixed-bucket histogram of milliseconds: cheap enough to update for every record."""

from __future__ import annotations

import bisect


class LagHistogram:
    """Milliseconds in fixed buckets: enough for p50/p90/p99 without keeping every value."""

    BOUNDS = (5, 10, 25, 50, 100, 250, 500, 1_000, 2_000, 5_000, 10_000, 30_000, 60_000)

    def __init__(self, bounds: tuple[int, ...] = BOUNDS) -> None:
        self.bounds = bounds
        self.counts = [0] * (len(bounds) + 1)
        self.total = 0
        self.sum_ms = 0.0

    def add(self, ms: float, count: int = 1) -> None:
        self.counts[bisect.bisect_left(self.bounds, ms)] += count
        self.total += count
        self.sum_ms += ms * count

    def quantile(self, q: float) -> float | None:
        """The bucket bound below which ``q`` of the values fall (an upper estimate)."""
        if not self.total:
            return None
        seen = 0
        for bound, count in zip((*self.bounds, float("inf")), self.counts, strict=True):
            seen += count
            if seen >= q * self.total:
                return bound
        return None

    def summary(self) -> dict[str, float | None]:
        return {f"p{int(q * 1000) / 10:g}": self.quantile(q) for q in (0.5, 0.9, 0.99, 0.999)}

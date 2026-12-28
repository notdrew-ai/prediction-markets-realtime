"""A fixed-bucket histogram of milliseconds: cheap enough to update for every record."""

from __future__ import annotations

import bisect


class LagHistogram:
    """Milliseconds in fixed buckets: enough for p50/p90/p99 without keeping every value. A
    quantile is only known to lie between two of these bounds, so where a slow second ends up
    they're close together."""

    BOUNDS = (
        5, 10, 25, 50, 100, 250, 500, 750, 1_000, 1_500, 2_000, 2_500, 3_000, 4_000, 5_000,
        7_500, 10_000, 15_000, 20_000, 30_000, 60_000,
    )  # fmt: skip

    def __init__(self) -> None:
        self.counts = [0] * (len(self.BOUNDS) + 1)
        self.total = 0
        self.sum_ms = 0.0

    def add(self, ms: float, count: int = 1) -> None:
        self.counts[bisect.bisect_left(self.BOUNDS, ms)] += count
        self.total += count
        self.sum_ms += ms * count

    def over(self, bound: int) -> int:
        """How many values were more than one of the bounds."""
        return sum(self.counts[self.BOUNDS.index(bound) + 1 :])

    def quantile(self, q: float) -> float | None:
        """The bucket bound below which ``q`` of the values fall (an upper estimate)."""
        if not self.total:
            return None
        seen = 0
        for bound, count in zip((*self.BOUNDS, float("inf")), self.counts, strict=True):
            seen += count
            if seen >= q * self.total:
                return bound
        return None

    def summary(self) -> dict[str, float | None]:
        return {f"p{int(q * 1000) / 10:g}": self.quantile(q) for q in (0.5, 0.9, 0.99, 0.999)}

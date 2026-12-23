"""An order book for one token, kept in memory and updated level by level.

Prices are stored as integers in millionths (``0.523`` -> ``523000``), so levels are
exact dict keys whatever the text looked like (``"0.5"`` and ``"0.50"`` are the same
level). Sizes stay floats: they're only summed and compared with zero. The best bid
and ask are kept up to date on every change, and recomputed only when the best level
itself empties.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

SCALE = 1_000_000  # price units per 1.0
INFINITY = float("inf")
PRICE_UNITS: dict[str, int] = {}  # price text -> units: prices sit on a tick grid, so few distinct texts
PRICE_UNITS_MAX = 100_000
_SHARED: dict[int, int] = {}  # units -> the one int object for them (see shared())


def shared(units: int) -> int:
    """The same int object for the same price, so a million price levels hold a few hundred
    objects between them, and finding a level rarely has to read its key from memory."""
    return _SHARED.setdefault(units, units) if len(_SHARED) < PRICE_UNITS_MAX else units


def to_units(price: Any) -> int | None:
    """A price as an integer number of millionths, or None if it isn't a number."""
    if type(price) is str:
        units = PRICE_UNITS.get(price)
        if units is not None:
            return units
    if price is None or price == "":
        return None
    try:
        units = round(float(price) * SCALE)
    except (TypeError, ValueError, OverflowError):  # Overflow: "inf", or "1e999"
        return None
    if type(price) is str and len(PRICE_UNITS) < PRICE_UNITS_MAX:
        PRICE_UNITS[price] = units = shared(units)
    return units


def to_size(size: Any) -> float | None:
    """A size as a number, or None if it isn't one: also not for infinity, which JSON can't
    write, so a book holding it couldn't be read back from a checkpoint."""
    try:
        value = float(size)
    except (TypeError, ValueError):
        return None
    return value if 0 <= value < INFINITY else None


class Book:
    __slots__ = ("asks", "asset", "best_ask", "best_bid", "bids", "epoch", "seq")

    def __init__(self, asset: str) -> None:
        self.asset = asset
        self.bids: dict[int, float] = {}
        self.asks: dict[int, float] = {}
        self.best_bid: int | None = None
        self.best_ask: int | None = None
        self.epoch: str | None = None
        self.seq: int | None = None

    def load(self, bids: Iterable[Mapping[str, Any]], asks: Iterable[Mapping[str, Any]]) -> int:
        """Replace the book with a snapshot; returns how many levels were unusable."""
        bad = 0
        self.bids, self.asks = {}, {}
        for levels, side in ((bids, self.bids), (asks, self.asks)):
            for level in levels:
                price, size = to_units(level.get("price")), to_size(level.get("size"))
                if price is None or size is None:
                    bad += 1
                    continue
                if size > 0:
                    side[price] = size
        self.best_bid = max(self.bids, default=None)
        self.best_ask = min(self.asks, default=None)
        return bad

    def set_level(self, is_bid: bool, price: int, size: float) -> None:
        """Set one level to its new total size (0 removes it)."""
        if is_bid:
            if size > 0:
                self.bids[price] = size
                if self.best_bid is None or price > self.best_bid:
                    self.best_bid = price
            elif self.bids.pop(price, None) is not None and price == self.best_bid:
                self.best_bid = max(self.bids, default=None)
        elif size > 0:
            self.asks[price] = size
            if self.best_ask is None or price < self.best_ask:
                self.best_ask = price
        elif self.asks.pop(price, None) is not None and price == self.best_ask:
            self.best_ask = min(self.asks, default=None)

    def top_sizes(self) -> tuple[float | None, float | None]:
        """Sizes at the best bid and the best ask."""
        bid = self.bids.get(self.best_bid) if self.best_bid is not None else None
        ask = self.asks.get(self.best_ask) if self.best_ask is not None else None
        return bid, ask

    def depth(self, levels: int) -> dict[str, Any]:
        """Top ``levels`` on each side, best first, as (price units, size)."""
        bids = sorted(self.bids.items(), reverse=True)[:levels]
        asks = sorted(self.asks.items())[:levels]
        return {"bids": bids, "asks": asks}

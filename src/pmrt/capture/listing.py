"""What capture records about the markets it subscribes: their names.

The raw topic held only market and token ids, so nothing downstream could say what a
book was about. After each listing it applies, capture now writes the markets that are
new or changed since its last write (question, outcome names in token order, event
title, group label, category, scheduled end) to the raw topic, as ``markets`` control
records on a session of its own, ``listing``. The normalizer turns each market into one
row per outcome token (``pm.outcomes.v1``), so a replay of the raw topic rebuilds the
names along with everything else, and the store check covers them.

Volume isn't written, so a market is written again only when its name, outcomes or end
date change, or when it comes back after leaving the listing. A new capture process writes
every market once, with its first listing. The price it last traded at, in the first
outcome's terms, goes with it as it is at that moment: the normalizer starts from it, and
follows the trades from there.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Any, Protocol

from pmrt import measure
from pmrt.capture.frames import Record, Session

LISTING = "listing"  # the session's connection name, and the records' key
BATCH = 200  # markets per record, ~60 KB


class Sink(Protocol):
    def send(self, record: Record) -> None: ...


class ListingRecorder:
    def __init__(self, sink: Sink, *, clock_ns: Callable[[], int] = time.time_ns) -> None:
        self.sink = sink
        self.session = Session(LISTING, clock_ns=clock_ns)
        self.written: dict[str, dict[str, Any]] = {}  # market id -> what was last written
        self.markets_written = 0

    def record(self, universe: measure.Universe) -> int:
        """Write the markets that are new or changed since the last call; returns how many."""
        changed = [
            (market_id, info)
            for market_id, info in universe.market_info.items()
            if self.written.get(market_id) != info
        ]
        for start in range(0, len(changed), BATCH):
            batch = [
                {"id": market_id, **info, "last_trade_price": universe.last_price.get(market_id)}
                for market_id, info in changed[start : start + BATCH]
            ]
            self.sink.send(self.session.control("markets", markets=batch))
        self.written = dict(universe.market_info)
        self.markets_written += len(changed)
        return len(changed)

    def summary(self) -> dict[str, Any]:
        """The session, in the shape the raw verifier reads (never closed: it ends with capture)."""
        return {
            "conn": LISTING,
            "session": self.session.id,
            "last_seq": self.session.last_seq,
            "data_records": 0,
            "reason": "capture stopped",
        }

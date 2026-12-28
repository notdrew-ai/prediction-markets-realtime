"""What each market paid, asked from the Gamma API once the market has left the listing.

When a market leaves the listing, capture asks for it by id, after every listing until it's
resolved, and writes what each outcome paid to the raw topic: ``results`` control records, on the
listing's session. The normalizer turns each into one row, so a replay of the raw topic rebuilds
it and the store check covers it (ADR 0029).

The market channel can announce results too, but capture doesn't ask for that. An announcement
comes once, so it can be missed, and it names a winner, which not every market has: one on a
match that was called off pays each side what it last traded at.

Which markets it's still waiting for is kept on disk, whatever the file's age, so the ones that
close while the platform is down are asked for when it's back. A deploy leaves another list beside
it: every market the store has no result for (``infra/vm/missing-results.sh``). That's how the
ones that closed before capture kept a list, or since the backup a new server started from, get
their result too.

A market can also leave the listing while it's open: soccer's totals and spreads are listed from
8 days before kickoff to 6 hours after it (``pmrt.soccer``), and a match that's put off moves out of
that. It's asked for like the others, and isn't overdue until it has closed.
"""

from __future__ import annotations

import json
import logging
import os
import time
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

import orjson

from pmrt import lanes, measure
from pmrt.capture.frames import Session
from pmrt.capture.listing import BATCH, Sink

log = logging.getLogger(__name__)

URL = f"{measure.GAMMA_URL}{measure.MARKETS_PATH}"
ASK = 100  # ids per request, the most Gamma takes
PATIENCE: dict[str, Any] = {"timeout_s": 10.0, "attempts": 2}  # with each request
GIVE_UP_S = 30 * 86_400  # a market that left the listing and never closed isn't asked for longer
MISSING = "missing-results.json"  # a list of market ids, next to the markets waited for


def paid(market: dict[str, Any]) -> dict[str, Any] | None:
    """What the raw topic gets about a resolved market: what a share of each outcome paid, in
    dollars, in the order of its tokens, and the dollars it had traded. None if it isn't resolved,
    or doesn't say what it paid."""
    # Newer markets have one field for it, older ones the other
    if "resolved" not in (market.get("resolutionStatus"), market.get("umaResolutionStatus")):
        return None
    tokens = measure.market_tokens(market)
    try:
        prices = json.loads(market.get("outcomePrices") or "[]")
        outcomes = json.loads(market.get("outcomes") or "[]")
        known = all(0 <= float(price) <= 1 for price in prices)
    except (TypeError, ValueError):
        return None
    if market.get("closed") is not True or not known or not len(tokens) == len(prices) == len(outcomes) > 0:
        return None
    return {
        "id": str(market.get("id")),
        "condition_id": market.get("conditionId"),
        "tokens": tokens,
        "outcomes": [str(name) for name in outcomes],
        "paid": [str(price) for price in prices],
        "closed": market.get("closedTime"),
        "volume": market.get("volumeNum"),
    }


class ResultRecorder:
    """``look`` asks, in the thread that lists the markets. ``record`` writes what it found, in
    the thread that owns the sink. Capture never runs both at once."""

    def __init__(
        self,
        sink: Sink,
        session: Session,
        *,
        path: Path | None = None,
        lanes: int = 1,
        lane: int = 0,
        get_json: measure.JsonGetter | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.sink = sink
        self.session = session
        self.path = path
        self.get_json = get_json or (lambda url, params: measure.http_get_json(url, params, **PATIENCE))
        self.clock = clock
        self.lanes, self.lane = lanes, lane
        self.waiting = _load(path, lanes, lane)  # market id -> when it left the listing, 0 while it's in it
        self.found: dict[str, dict[str, Any]] = {}
        self.still_open: set[str] = set()  # of those that left the listing, by the last look()
        self.written: set[str] = set()  # by the last record(): waited for until the next one
        self.results_written = 0

    def look(self, listed: Iterable[str]) -> int:
        """Ask for every market that has left the listing. Returns how many results it found."""
        now, listed = self.clock(), set(listed)
        self.waiting.update(dict.fromkeys(listed, 0.0))
        for market in self._missing():
            self.waiting.setdefault(market, now)
        for market, left in list(self.waiting.items()):
            if market not in listed and not left:
                self.waiting[market] = now
            elif left and now - left > GIVE_UP_S:
                log.warning("market %s left the listing 30 days ago and never got a result", market)
                del self.waiting[market]
        ask = [m for m, left in self.waiting.items() if left and m not in self.written]
        for start in range(0, len(ask), ASK):
            params = {"id": ask[start : start + ASK], "closed": "any", "limit": ASK}
            try:
                markets = self.get_json(URL, params).get("markets") or []
            except Exception as exc:  # they stay on the list, for the next look
                log.warning("couldn't ask for %d results: %r", len(ask) - start, exc)
                break
            for market in markets:
                self.still_open.discard(str(market.get("id")))
                if market.get("closed") is False:
                    self.still_open.add(str(market.get("id")))
                elif (result := paid(market)) is not None:
                    self.found[result["id"]] = result
        self.still_open &= set(ask)
        return len(self.found)

    def record(self) -> int:
        """Write the results found, and save which markets are still waited for. Returns how many
        results it wrote. Until the next call those stay on the list, in case capture stops before
        the broker has them: they'd be written once more, which makes the same rows."""
        for market in self.written:
            self.waiting.pop(market, None)
        found = list(self.found.values())
        for start in range(0, len(found), BATCH):
            self.sink.send(self.session.control("results", markets=found[start : start + BATCH]))
        self.written, self.found = set(self.found), {}
        self.results_written += len(found)
        if self.path:
            try:
                _save(self.path, self.waiting)  # with what the last look() took from the missing ones
                self.path.with_name(MISSING).unlink(missing_ok=True)
            except OSError:
                log.exception("couldn't save the markets waited for to %s", self.path)
        return len(found)

    def _missing(self) -> list[str]:
        """This lane's part of the markets the store has no result for, if a deploy left a list."""
        if self.path is None:
            return []
        try:
            ids = orjson.loads(self.path.with_name(MISSING).read_bytes())
            return [m for m in map(str, ids) if lanes.lane_of(m, self.lanes) == self.lane]
        except FileNotFoundError:
            return []
        except (OSError, ValueError, TypeError) as exc:
            log.warning("ignoring the list of missing results: %r", exc)
            return []

    def overdue(self) -> int:
        """Markets that have left the listing and have no result yet, without the ones still open."""
        known = self.written | self.still_open
        return sum(1 for market, left in self.waiting.items() if left and market not in known)


def _save(path: Path, waiting: dict[str, float]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("wb") as out:
        out.write(orjson.dumps(waiting))
        out.flush()
        os.fsync(out.fileno())
    os.replace(tmp, path)


def _load(path: Path | None, count: int, lane: int) -> dict[str, float]:
    """This lane's part of the saved list; nothing if there's none, or it can't be read."""
    if path is None:
        return {}
    try:
        saved = orjson.loads(path.read_bytes())
        return {str(m): float(left) for m, left in saved.items() if lanes.lane_of(str(m), count) == lane}
    except FileNotFoundError:
        return {}
    except (OSError, ValueError, TypeError, AttributeError) as exc:
        log.warning("ignoring the saved list of markets %s: %r", path, exc)
        return {}

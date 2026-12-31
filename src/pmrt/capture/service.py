"""Runs every connection, keeps the token universe current, and drives the sink.

The universe is P1's: every open market with at least $1,000 of lifetime volume,
listed from the Gamma API. Each market's tokens share one connection, because a
``price_change`` carries all of a market's tokens and goes to every connection holding
any of them: split across two connections, each update arrived twice (measured
2026-12-18: 570 messages/s dealt by token, 235 grouped by market, same universe).
Connections hold at most 494 tokens, under the ~500 where the source stops sending
books.

Every ``refresh_s`` the universe is listed again, however long the last listing took. New
markets go to the connection with the most room (or a new one), and markets that closed are
unsubscribed, all on the open sockets, with one message each. Given the last listing
(``cached``), the service connects from it without waiting for a new one, and lists again at
once (see ``universe_cache``). Given the connections' last token lists too (``cached_plan``),
it opens the same connections with the same tokens, so a restart moves none of them. After
every listing it applies, it reports the listing and the plan (``on_planned``), so they can be
saved together.

All connections share one thread, which sleeps ``pause_s`` between rounds of reading.
Handled one at a time, as it arrives, every frame wakes this process and costs a few system
calls; the frames of 10 ms share them (ADR 0021). After each round the sink sends a message
on, if one is due and the broker isn't behind (ADR 0027).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Protocol

from pmrt import measure
from pmrt.capture.connection import WS_URL, Connection
from pmrt.capture.sinks import Sink

log = logging.getLogger(__name__)


@dataclass
class Markets:
    """Tokens grouped by market, busiest market first."""

    tokens: dict[str, list[str]] = field(default_factory=dict)  # market id -> its tokens

    @classmethod
    def from_universe(cls, universe: measure.Universe) -> Markets:
        grouped: dict[str, list[str]] = {}
        for token in universe.tokens:
            grouped.setdefault(universe.token_market.get(token, token), []).append(token)
        return cls(grouped)

    def all_tokens(self) -> list[str]:
        return [t for group in self.tokens.values() for t in group]


def plan(markets: Markets, max_tokens: int) -> list[list[str]]:
    """First assignment of tokens to connections, each market on one connection."""
    token_market = {t: m for m, group in markets.tokens.items() for t in group}
    return measure.assign_shards_by_market(markets.all_tokens(), token_market, max_tokens)


UniverseFetcher = Callable[[], measure.Universe]


class Events(Protocol):
    """What the service reports, for metrics."""

    def frames(self, conn: str, count: int, size: int, last_ns: int) -> None:
        """Frames and bytes a connection received since the last report (one a second)."""

    def packets(self, count: int, out_of_order: int, unread: int) -> None:
        """What arrived on every connection's socket together, so far, and what waits to be read."""

    def opened(self, conn: str) -> None: ...

    def closed(self, conn: str, reason: str) -> None: ...


class CaptureService:
    def __init__(
        self,
        sink: Sink,
        fetch_universe: UniverseFetcher,
        *,
        max_tokens: int = 494,
        refresh_s: float = 300.0,
        stagger_s: float = 0.5,
        poll_s: float = 0.05,
        pause_s: float = 0.01,
        url: str = WS_URL,
        events: Events | None = None,
        on_stats: Callable[[dict[str, int]], None] | None = None,
        on_plan: Callable[[int, int], None] | None = None,
        on_started: Callable[[], None] | None = None,
        connection_kwargs: dict[str, Any] | None = None,
        cached: measure.Universe | None = None,
        cached_plan: list[list[str]] | None = None,
        on_planned: Callable[[measure.Universe, list[list[str]]], None] | None = None,
        name_prefix: str = "c",
    ) -> None:
        self.sink = sink
        self.name_prefix = name_prefix  # "c" (c000, c001, ...), or a lane's ("l1c")
        self.fetch_universe = fetch_universe
        self.cached = cached
        self.cached_plan = cached_plan
        self.on_planned = on_planned
        self.max_tokens = max_tokens
        self.refresh_s = refresh_s
        self.stagger_s = stagger_s
        self.poll_s = poll_s
        self.pause_s = pause_s
        self.url = url
        self.events = events
        self.on_stats = on_stats
        self.on_plan = on_plan
        self.on_started = on_started
        self.connection_kwargs = connection_kwargs or {}
        self.connections: list[Connection] = []
        self.market_conn: dict[str, Connection] = {}
        self.markets = Markets()
        self.tasks: list[asyncio.Task[None]] = []
        self.reported: dict[str, tuple[int, int]] = {}  # conn -> frames and bytes in the metrics
        self.refreshes = 0
        self.started_at = 0.0
        self.started_from_cache = False
        self.resumed_plan = False

    async def run(self, stop: asyncio.Event) -> None:
        self.started_at = time.time()
        first_refresh_s = self.refresh_s
        if self.cached is not None and self.cached.tokens:
            universe = self.cached  # reconnect now; the fresh listing follows at once
            self.started_from_cache, first_refresh_s = True, 0.0
        else:
            try:
                universe = await asyncio.to_thread(self.fetch_universe)
            except Exception:
                if stop.is_set():  # that's why it ended
                    return
                raise
        markets = Markets.from_universe(universe)
        shards = self._resumable(self.cached_plan) if self.started_from_cache else None
        self.resumed_plan = shards is not None
        poller = asyncio.create_task(self._poll(stop))
        pacer = asyncio.create_task(self._pace())
        try:
            for tokens in shards if shards is not None else plan(markets, self.max_tokens):
                if stop.is_set():
                    break
                self._start(tokens, stop)
                await asyncio.sleep(self.stagger_s)  # spread the snapshot bursts
            self.markets = markets
            self._index()
            self._report_plan()
            if not self.started_from_cache:
                self._planned(universe)  # a resumed plan is already saved
            if self.on_started:
                self.on_started()
            await self._refresh_loop(stop, first_refresh_s)
        finally:
            stop.set()
            await asyncio.gather(*self.tasks, return_exceptions=True)
            for task in (poller, pacer):
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

    def apply(self, markets: Markets, stop: asyncio.Event) -> dict[str, int]:
        """Subscribe new markets and unsubscribe closed ones on the open connections, with one
        message each: the first listing after an update can bring thousands."""
        gone = [m for m in self.markets.tokens if m not in markets.tokens]
        new = [m for m in markets.tokens if m not in self.markets.tokens]
        leaving: dict[Connection, list[str]] = {}
        for market in gone:
            conn = self.market_conn.pop(market, None)
            if conn is not None:
                leaving.setdefault(conn, []).extend(self.markets.tokens[market])
        for conn, tokens in leaving.items():
            conn.remove(tokens)

        held = {conn: len(conn.tokens) for conn in self.connections}
        joining: dict[Connection, list[str]] = {}
        created = 0
        for market in new:
            tokens = markets.tokens[market]
            conn = min(held, key=held.__getitem__, default=None)  # the one with the most room
            if conn is None or held[conn] + len(tokens) > self.max_tokens:
                conn = self._start([], stop, wait_s=created * self.stagger_s)
                held[conn] = 0
                created += 1
            held[conn] += len(tokens)
            joining.setdefault(conn, []).extend(tokens)
            self.market_conn[market] = conn
        for conn, tokens in joining.items():
            conn.add(tokens)  # a new one isn't open yet: it subscribes to all of these when it is
        self.markets = markets
        self._report_plan()
        return {"new_markets": len(new), "closed_markets": len(gone), "new_connections": created}

    def _start(self, tokens: list[str], stop: asyncio.Event, wait_s: float = 0.0) -> Connection:
        conn = Connection(
            f"{self.name_prefix}{len(self.connections):03d}",
            tokens,
            self.sink,
            url=self.url,
            on_open=self.events.opened if self.events else None,
            on_close=self.events.closed if self.events else None,
            **self.connection_kwargs,
        )
        self.connections.append(conn)
        self.tasks.append(asyncio.create_task(conn.run(stop, wait_s=wait_s), name=conn.name))
        return conn

    def _resumable(self, saved: list[list[str]] | None) -> list[list[str]] | None:
        """The saved plan, if every connection in it still fits ``max_tokens``."""
        if not saved:
            return None
        if any(len(shard) > self.max_tokens for shard in saved):
            log.warning("the saved plan has a connection over %d tokens; dealing again", self.max_tokens)
            return None
        return saved

    def _planned(self, universe: measure.Universe) -> None:
        if self.on_planned is None:
            return
        try:
            self.on_planned(universe, [list(c.tokens) for c in self.connections])
        except Exception:  # saving is a convenience; capture carries on without it
            log.exception("couldn't hand over the plan")

    def _index(self) -> None:
        owner = {t: c for c in self.connections for t in c.tokens}
        self.market_conn = {
            m: owner[group[0]] for m, group in self.markets.tokens.items() if group[0] in owner
        }

    def _report_plan(self) -> None:
        if self.on_plan:
            self.on_plan(len(self.connections), sum(len(c.tokens) for c in self.connections))

    async def _refresh_loop(self, stop: asyncio.Event, first_wait_s: float) -> None:
        wait_s = first_wait_s
        while not stop.is_set():
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=wait_s)
            if stop.is_set():
                return
            began = time.monotonic()
            try:
                universe = await asyncio.to_thread(self.fetch_universe)
                markets = Markets.from_universe(universe)
            except Exception:  # a failed listing keeps the current universe
                if stop.is_set():  # and one that ended because of that is no failure
                    return
                log.exception("universe refresh failed; keeping the current one")
            else:
                if markets.tokens:
                    change = self.apply(markets, stop)
                    self._planned(universe)
                    self.refreshes += 1
                    log.info("universe refreshed: %s", change)
                else:
                    log.warning("universe refresh returned no markets; keeping the current one")
            # From when this one began, because it takes minutes itself. A slow API still gets a break
            wait_s = max(self.refresh_s - (time.monotonic() - began), self.refresh_s / 5)

    async def _poll(self, stop: asyncio.Event) -> None:
        """Serve the sink's delivery callbacks and drain its overflow."""
        last_stats = 0.0
        while True:
            self.sink.poll()
            if self.sink.broken and not stop.is_set():  # Docker starts it again, with a new client
                log.critical("the broker doesn't get everything any more (%s): stopping", self.sink.broken)
                stop.set()
            now = time.monotonic()
            if now - last_stats >= 1.0:
                if self.on_stats:
                    self.on_stats(self.sink.stats())
                self._report_frames()
                last_stats = now
            if stop.is_set() and all(t.done() for t in self.tasks):
                return
            await asyncio.sleep(self.poll_s)

    def _report_frames(self) -> None:
        if self.events is None:
            return
        for conn in self.connections:
            frames, size = self.reported.get(conn.name, (0, 0))
            if conn.frames != frames:
                self.events.frames(conn.name, conn.frames - frames, conn.bytes - size, conn.last_frame_ns)
                self.reported[conn.name] = conn.frames, conn.bytes
            conn.look()
        self.events.packets(
            sum(c.packets for c in self.connections),
            sum(c.out_of_order for c in self.connections),
            sum(c.unread for c in self.connections),
        )

    async def _pace(self) -> None:
        """Between rounds of the event loop, sleep: on purpose without giving the loop back,
        so that frames pile up in the sockets and the next round reads them together."""
        while self.pause_s:
            time.sleep(self.pause_s)
            await asyncio.sleep(0)  # one round: every socket with data, every timer due
            self.sink.end_round()

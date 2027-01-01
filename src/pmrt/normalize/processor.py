"""Turns raw records into books and derived events, and checks every change two ways.

For each token it keeps a book (``Book``), loaded from ``book`` snapshots and updated
by every ``price_change`` entry (``BUY`` sets a bid level, ``SELL`` an ask level, to
the new total size; 0 removes the level). Two independent checks run on each one:

- **``seq``**, within an ``epoch``: the next number is in order; a jump means updates
  were missed at the source (published as a gap); an older number is skipped rather
  than applied, since it would overwrite newer state.
- **Polymarket's own best bid and ask** against the rebuilt book, after each message.
  The values on an entry describe the state after the whole message (live: 100% per
  message, 99.53% per entry), and ``best_bid_ask`` events arrive just before the change
  they describe (live: 100% against the book after the token's next change).

A third compares every level: when Polymarket sends a whole book with the epoch and number the
rebuilt one is at, the two must be the same. And a fourth asks whether a quiet book was quiet: after a
gap every book comes again, and says when it last changed. If that was before the gap, and that change
never came, the connection had stopped getting this book without a word.

Derived events (``derived``) go to ``emit``: trades; top-of-book changes, once per
message; depth at the end of each minute in which a token changed; every book every
15 minutes, and every token's liquidity and last trade on the hour; what was received,
every minute; gaps; and market lifecycle events. Minute, quarter-hour and hourly rows are exact:
a token's row is written just before its first change in a later period (so the book
is still as it was when the period ended), and a sweep driven by the newest event time
writes the rest once ``lateness_ms`` has passed, over ``SWEEP_MS``: not all at once, and not in
the half minute after a boundary, when the server gets the least CPU time (ADR 0028). A late
change re-writes its row under the same id, so the stored row ends up complete.

A snapshot's own ``timestamp`` is when that book last changed, which can be hours ago
for a quiet token (one live run spanned 7 hours of them), so snapshots are placed at the
time capture received them instead.
"""

from __future__ import annotations

from collections import Counter, deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import orjson

from pmrt.capture.frames import CONTROL
from pmrt.measure import as_int
from pmrt.normalize import derived
from pmrt.normalize.book import INFINITY, PRICE_UNITS, Book, shared, to_size, to_units
from pmrt.normalize.histogram import LagHistogram

Emit = Callable[[str, dict[str, Any]], None]
RECENT_MARKETS = 50_000  # lifecycle events are de-duplicated against this many recent markets
STATE_VERSION = 2  # of Processor.state(); restore() also reads 1 (levels as [price, size] lists)
MINUTE_NS = derived.MINUTE_MS * 1_000_000
QUIET_MS = 60_000  # a connection that delivered nothing for this long before a boundary may be dead
RECENT_TRADES = 20_000  # recent trades kept for the identical-trade metric
SETTLED_MS = 35_000  # of event time from the end of a minute to its sweep, past the slow half minute
SWEEP_MS = 20_000  # ... over which the sweep writes the rows still open, before the next minute ends
SWEEP_AT_ONCE = 100  # tokens it starts with: so few hold nothing up
MINUTES_KEPT = 7 * 24 * 60  # per-minute activity counts kept for the summary
BEST_BID_ASK = b'"event_type":"best_bid_ask"}'  # how such a frame ends
UNREAD: Any = object()  # a size at the top that no change has touched
ASK_EMPTY = {None, 0, 1_000_000}  # how an empty ask side is written: absent, "0" or "1"
BID_EMPTY = {None, 0}
ON_TIME_MS = 5_000  # a change from this long before a gap should have come before it
COMPLETE, INCOMPLETE = "nothing missed", "a change missed"  # a book until a gap, by its next copy


@dataclass(slots=True)
class Track:
    """One token: its book, and the bookkeeping for its derived rows. One object, so a change
    looks its token up once (most of the time goes on memory that isn't in the CPU's cache)."""

    market: str
    book: Book
    minute: int | None = None  # the minute of the last change applied
    depth_written: bool = True  # a depth row exists for that minute
    quarter: int | None = None  # the quarter-hour the book was last known in
    last_trade: int | None = None  # the price its market last traded at, in this token's terms ...
    last_trade_ts: int | None = None  # ... and when; None while that's still the listing's price
    trades: int = 0  # this token's since the last hourly row, with their shares and dollars
    shares: float = 0.0
    usd: float = 0.0


class Processor:
    def __init__(
        self,
        emit: Emit | None = None,
        *,
        lane: int = 0,
        lateness_ms: int = SETTLED_MS,
        on_bad: Callable[[str, bytes, str], None] | None = None,
        check_entries: bool = False,
        check_bba: bool = False,
    ) -> None:
        self.emit_fn = emit
        # Two diagnostics, off in the service (they cost a third of its time and their
        # findings are in): best prices after every entry, not only every message (entries
        # carry the state after their whole message), and against best_bid_ask events
        # (sent just before the change they describe).
        self.check_entries = check_entries
        self.check_bba = check_bba
        self.lane = lane  # whose records these are (pmrt.lanes), for the coverage rows
        self.on_bad = on_bad  # (conn, payload, reason) for frames that can't be read
        self.lateness_ms = lateness_ms
        self.tracks: dict[str, Track] = {}
        self.asset_conn: dict[str, str] = {}
        self.unsynced: set[str] = set()  # assets whose connection closed since their last snapshot
        self.closed_at: dict[str, tuple[int, str | None]] = {}  # conn -> (its last recv_ns, reason)
        self.last_recv_ns: dict[str, int] = {}  # conn -> newest record's receive time
        self.numbers: dict[str, tuple[str, int]] = {}  # conn -> newest record's session, and number in it
        self.records_missing = 0  # numbers that were skipped ...
        self.missed_ns = 0  # ... and when the newest record behind such a hole was received
        self.behind_ms: dict[str, int] = {}  # conn -> how late its newest price change came
        self.counts: Counter[str] = Counter()
        self.events: Counter[Any] = Counter()  # by event_type; merged into counts in the summary
        self.seq: Counter[str] = Counter()
        self.missing = 0
        self.check: Counter[str] = Counter()
        self.levels: Counter[str] = Counter(dict.fromkeys(LEVELS, 0))  # snapshots against rebuilt books
        self.cut_ms: dict[str, int] = {}  # conn -> when its last gap began
        self.until_gaps: Counter[str] = Counter({COMPLETE: 0, INCOMPLETE: 0})  # books that came again
        self.empty_forms: Counter[str] = Counter()  # how empty sides are written, to learn the convention
        # Bounded: a service runs for weeks. Lifecycle events reach every connection within
        # seconds, so recent markets are enough to keep one of each.
        self.new_markets: dict[str, None] = {}
        self.resolved_markets: dict[str, None] = {}
        self.recent_trades: dict[str, tuple[str, int, int, bytes]] = {}  # content -> first copy (metric)
        self.pending_bba: dict[str, tuple[Any, Any]] = {}  # asset -> best_bid_ask waiting for its change
        # From capture's listing: a token's market's other token, and the price the market last
        # traded at when it was listed, in this token's terms
        self.listed: dict[str, tuple[str, int | None]] = {}
        # Tokens whose books were dropped, recent ones only: changes the server sent before
        # it saw the unsubscribe arrive after it, and are counted apart.
        self.evicted: dict[str, None] = {}
        self.top_changes: Counter[str] = Counter()
        self.active_by_minute: dict[int, set[str]] = {}  # minutes not yet swept
        self.active_counts: deque[int] = deque(maxlen=MINUTES_KEPT)  # tokens changed, swept minutes
        self.emitted: Counter[str] = Counter()
        self.source_lag = LagHistogram()  # price changes: event time to receive time, ms
        self.changes_by_conn: Counter[str] = Counter()  # price changes per connection
        self.late_by_conn: Counter[str] = Counter()  # ... received more than LATE_MS after their time
        self.clock: int | None = None  # newest event time seen, ms
        self.swept_minute: int | None = None
        self.swept_quarter: int | None = None
        self.next_sweep_ms = 0  # event time before which there's nothing new to sweep
        self.sweep: list[Track] = []  # the tokens of a sweep that's under way ...
        self.sweep_done = 0  # ... how many of them have had their turn
        self.sweep_from = 0  # ... and the event time it began
        self.minute_end_ns = 0  # the minute frames are being received in ends here ...
        self.minute_from = (0, 0, 0)  # ... and began at these counts (_received)
        self.first_ms: int | None = None
        self.last_ms: int | None = None

    @property
    def books(self) -> dict[str, Book]:
        """Every token's book (for checks and tests; the code here goes through ``tracks``)."""
        return {asset: track.book for asset, track in self.tracks.items()}

    # --- checkpoints -------------------------------------------------------------------

    def state(self) -> dict[str, Any]:
        """Everything the derived rows depend on, so a restarted normalizer carries on as
        if it had never stopped: books, per-token minute and quarter-hour progress, the
        sweep clock, and what each connection last did. Counters and diagnostics start
        again from zero; they describe a process, not the data.

        The books' price levels are the live dicts, not copies (copying ~3 million levels
        was most of a save's time), so encode the state before processing anything else."""
        return {
            "version": STATE_VERSION,
            "books": [[asset, b.epoch, b.seq, b.bids, b.asks] for asset, b in self.books.items()],
            "tracks": [
                [asset, t.market, t.minute, t.depth_written, t.quarter] for asset, t in self.tracks.items()
            ],
            # Apart from the tracks, so the version before this one can still load the state (a
            # rollback), and this one a state saved without them
            "trades": [
                [asset, t.last_trade, t.last_trade_ts, t.trades, t.shares, t.usd]
                for asset, t in self.tracks.items()
                if t.last_trade is not None
            ],
            "listed": [  # one entry a market
                [asset, other, price] for asset, (other, price) in self.listed.items() if asset < other
            ],
            "asset_conn": self.asset_conn,
            "unsynced": sorted(self.unsynced),
            "closed_at": {conn: [ns, reason] for conn, (ns, reason) in self.closed_at.items()},
            "last_recv_ns": self.last_recv_ns,
            "numbers": self.numbers,
            "behind_ms": self.behind_ms,
            "receiving": [self.minute_end_ns, self._this_minute()[0]],
            "receiving_updates": self._this_minute()[1:],  # apart, for a rollback, like the trades
            "clock": self.clock,
            "swept_minute": self.swept_minute,
            "swept_quarter": self.swept_quarter,
            "sweep_from": self.sweep_from if self.sweep else None,
            "new_markets": list(self.new_markets),
            "resolved_markets": list(self.resolved_markets),
        }

    def restore(self, state: dict[str, Any]) -> None:
        """Load what ``state()`` saved (after a round trip through JSON)."""
        if state.get("version") not in (1, STATE_VERSION):
            raise ValueError(f"checkpoint state version {state.get('version')}, expected {STATE_VERSION}")
        books = {}
        for asset, epoch, seq, bids, asks in state["books"]:
            book = books[asset] = Book(asset)
            book.epoch, book.seq = epoch, seq
            book.bids = {shared(int(price)): float(size) for price, size in _levels(bids)}
            book.asks = {shared(int(price)): float(size) for price, size in _levels(asks)}
            book.best_bid = max(book.bids, default=None)
            book.best_ask = min(book.asks, default=None)
        self.tracks = {
            asset: Track(market, books[asset], minute, written, quarter)
            for asset, market, minute, written, quarter in state["tracks"]
        }
        for asset, last_trade, last_trade_ts, trades, shares, usd in state.get("trades", ()):
            track = self.tracks[asset]
            track.last_trade, track.last_trade_ts = last_trade, last_trade_ts
            track.trades, track.shares, track.usd = trades, shares, usd
        self.listed = {}
        for asset, other, price in state.get("listed", ()):
            self._pair(asset, other, price)
        self.asset_conn = dict(state["asset_conn"])
        self.unsynced = set(state["unsynced"])
        self.closed_at = {conn: (ns, reason) for conn, (ns, reason) in state["closed_at"].items()}
        self.last_recv_ns = dict(state["last_recv_ns"])
        self.numbers = {conn: (session, n) for conn, (session, n) in state.get("numbers", {}).items()}
        self.behind_ms = dict(state.get("behind_ms", {}))
        self.minute_end_ns, frames = state.get("receiving", (0, 0))
        so_far = (frames, *state.get("receiving_updates", (0, 0)))
        self.minute_from = tuple(all_ - n for all_, n in zip(self._received(), so_far, strict=True))
        self.clock, self.swept_minute, self.swept_quarter = (
            state["clock"],
            state["swept_minute"],
            state["swept_quarter"],
        )
        self.sweep, self.sweep_done, self.sweep_from = [], 0, state.get("sweep_from") or 0
        if self.sweep_from:  # from the start again: who had a turn has nothing left to write
            self.sweep = list(self.tracks.values())
        self.new_markets = dict.fromkeys(state["new_markets"])
        self.resolved_markets = dict.fromkeys(state["resolved_markets"])

    # --- input -----------------------------------------------------------------------

    def record(
        self,
        conn: str,
        kind: str,
        payload: bytes,
        recv_ns: int = 0,
        position: str | tuple[str, int] | None = None,
    ) -> None:
        """One raw record. ``position`` names it in the raw topic (session and number, or
        the two joined by a colon); trades take their id from it, and a number that's
        missing shows here."""
        if type(position) is tuple:
            session, number = position
            before = self.numbers.get(conn)
            self.numbers[conn] = position
            if before is not None:
                due = before[1] + 1 if before[0] == session else 1
                if number > due:
                    self._hole(conn, number - due, recv_ns)
        if kind == CONTROL:
            self._control(conn, payload, recv_ns)
            self.last_recv_ns[conn] = recv_ns
            return
        if recv_ns:
            self.last_recv_ns[conn] = recv_ns
            if recv_ns >= self.minute_end_ns:
                self._next_minute(recv_ns)
        self.counts["frames"] += 1
        if payload.endswith(BEST_BID_ASK) and not self.check_bba:
            self.events["best_bid_ask"] += 1  # only a diagnostic reads them, and capture stopped asking
            return
        try:
            data = orjson.loads(payload)
        except orjson.JSONDecodeError:
            self.counts["unparsable_frames"] += 1
            if self.on_bad is not None:
                self.on_bad(conn, payload, "unparsable JSON")
            return
        recv_ms = recv_ns // 1_000_000 if recv_ns else None
        if type(data) is dict:  # most frames hold one event
            self._event(conn, data, recv_ms, position, 0)
            return
        for i, event in enumerate(data if isinstance(data, list) else [data]):
            if isinstance(event, dict):
                self._event(conn, event, recv_ms, position, i)
            else:
                self.counts["non_object_events"] += 1

    def unreadable(self, value: bytes, reason: str) -> None:
        """A message of the raw topic that isn't what capture writes."""
        self.counts["unreadable_messages"] += 1
        if self.on_bad is not None:
            self.on_bad("", value, reason)

    def finish(self) -> None:
        """Write the rows still open (end of a replay or a clean shutdown): each token's
        depth for its last minute, and its book at any quarter-hour boundary it has passed
        without a row yet. A token with a boundary still unwritten hasn't changed since
        (a change writes it first), so its book now is its book at that boundary. And the
        minute being received, which is written again, complete, if more frames follow."""
        self._write_coverage()
        self.sweep = []
        quarter = self.clock // derived.QUARTER_MS if self.clock is not None else None
        for track in self.tracks.values():
            self._write_depth(track)
            if quarter is not None:
                self._write_books_until(track, quarter)

    def _next_minute(self, recv_ns: int) -> None:
        """The first frame received in a new minute."""
        self._write_coverage()
        self.minute_end_ns = (recv_ns // MINUTE_NS + 1) * MINUTE_NS
        self.minute_from = self._received()

    def _received(self) -> tuple[int, int, int]:
        """What has come in so far: frames, updates, and the updates that came late."""
        return self.counts["frames"], self.source_lag.total, self.source_lag.over(derived.LATE_UPDATE_MS)

    def _this_minute(self) -> tuple[int, ...]:
        return tuple(now - then for now, then in zip(self._received(), self.minute_from, strict=True))

    def _write_coverage(self) -> None:
        if self.minute_end_ns:
            minute = (self.minute_end_ns - MINUTE_NS) // 1_000_000
            books, connections = len(self.tracks), len(set(self.asset_conn.values()))
            row = derived.coverage_1m(
                self.lane, minute, *self._this_minute(), books, len(self.unsynced), connections
            )
            self._emit("coverage_1m", row)

    def _control(self, conn: str, payload: bytes, recv_ns: int) -> None:
        try:
            control = orjson.loads(payload)
            event = control.get("event")
        except (orjson.JSONDecodeError, AttributeError):
            self.counts["bad_control_records"] += 1
            return
        self.counts[f"control.{event}"] += 1
        if event == "connected" and conn in self.last_recv_ns and conn not in self.closed_at:
            # A new session with no "closed" before it: capture stopped abruptly (a crash or
            # a kill), so the gap runs from the last record the old session delivered.
            self.counts["sessions_ended_without_close"] += 1
            event, recv_ns, control = (
                "closed",
                self.last_recv_ns[conn],
                {"reason": "capture stopped abruptly"},
            )
        if event == "closed":
            # The gap runs from the last thing the connection received, which for one that died
            # is half a minute before capture gave up on it. Older records don't say when
            since = min(recv_ns, control.get("last_recv_ns") or recv_ns)
            self._closed(conn, since, recv_ns, control.get("reason"))
        elif event == "subscribed":
            if conn in self.closed_at:
                self._gap(conn, recv_ns)
            assets = control.get("assets")  # the connection's whole set (older records: counts only)
            if isinstance(assets, list):
                now = set(assets)
                for asset in [a for a, owner in self.asset_conn.items() if owner == conn and a not in now]:
                    self._evict(asset)
        elif event == "unsubscribe":
            for asset in control.get("assets") or ():
                if self.asset_conn.get(asset) == conn:  # not if another connection feeds it now
                    self._evict(asset)
        elif event == "markets":
            self._markets(control.get("markets"), recv_ns // 1_000_000)
        elif event == "results":
            for market in control.get("markets") or ():
                row = derived.market_closed(market)
                if row is None:
                    self.counts["bad_market_records"] += 1
                else:
                    self._emit("lifecycle", row)

    def _closed(self, conn: str, since: int, until: int, reason: str | None) -> None:
        """The connection's books are out of date from here on, each until its next snapshot. One that
        had fallen behind had only got to what happened that much earlier."""
        mine = [asset for asset, owner in self.asset_conn.items() if owner == conn]
        since -= max(0, self.behind_ms.pop(conn, 0)) * 1_000_000
        self.closed_at[conn] = (since, reason)
        self.unsynced.update(mine)
        for asset in mine:  # rows of what has ended, while it's known until when this one was live
            self._roll(self.tracks[asset], until // 1_000_000)

    def _hole(self, conn: str, missing: int, recv_ns: int) -> None:
        """Capture numbered records that never got here (ADR 0041). A book may have missed a change in
        them, or the snapshot after a restart, so it's as if the connection had been cut meanwhile."""
        self.records_missing += missing
        self.missed_ns = recv_ns
        if conn not in self.closed_at:
            if conn not in self.asset_conn.values():
                return  # it has no books: the listing, with names and results
            last = self.last_recv_ns.get(conn, recv_ns)
            self._closed(conn, last, last, "records lost before the broker")
        self._gap(conn, recv_ns)

    def _gap(self, conn: str, until: int) -> None:
        """The connection is subscribed again, and its books come again right after this."""
        since, reason = self.closed_at.pop(conn)
        self.cut_ms[conn] = since // 1_000_000
        self._emit("gap", derived.session_gap(conn, since, until, reason))

    def _markets(self, markets: Any, listed_ms: int) -> None:
        """Capture's listing (see ``pmrt.capture.listing``): one row per outcome token,
        with what its market is called; and which two tokens make a market, with the price
        it last traded at, for the trades (``_traded``)."""
        for market in markets if isinstance(markets, list) else ():
            tokens = market.get("tokens") if isinstance(market, dict) else None
            if not isinstance(tokens, list):
                self.counts["bad_market_records"] += 1
                continue
            names = market.get("outcomes")
            names = names if isinstance(names, list) and len(names) == len(tokens) else [None] * len(tokens)
            for index, (asset, name) in enumerate(zip(tokens, names, strict=True)):
                self._emit("outcome", derived.outcome(str(asset), index, name, market, listed_ms))
            if len(tokens) == 2:
                price = to_units(market.get("last_trade_price"))
                self._pair(str(tokens[0]), str(tokens[1]), price if price and price < derived.SCALE else None)

    def _pair(self, first: str, second: str, price: int | None) -> None:
        """Two tokens are one market, which last traded at ``price`` in the first one's terms
        (what one of them costs, the other one doesn't)."""
        mirrored = None if price is None else derived.SCALE - price
        for asset, other, own in ((first, second, price), (second, first, mirrored)):
            self.listed[asset] = (other, own)
            track = self.tracks.get(asset)
            if track is not None and track.last_trade_ts is None:
                track.last_trade = own

    def _evict(self, asset: str) -> None:
        """Drop the book of a token capture no longer subscribes (its market closed). Its
        open rows are written first, as finish() would. Kept, the book would never change
        again, yet stay in memory and in every checkpoint, and be written as a book row
        every quarter hour for as long as the service runs."""
        track = self.tracks.pop(asset, None)
        if track is not None:
            self._write_depth(track)
            if self.clock is not None:
                self._write_books_until(track, self.clock // derived.QUARTER_MS)
        self.asset_conn.pop(asset, None)
        self.unsynced.discard(asset)
        self.pending_bba.pop(asset, None)
        self.listed.pop(asset, None)
        self.evicted[asset] = None
        if len(self.evicted) > RECENT_MARKETS:
            del self.evicted[next(iter(self.evicted))]
        self.counts["books_evicted"] += 1

    def _event(
        self,
        conn: str,
        event: dict[str, Any],
        recv_ms: int | None = None,
        position: str | tuple[str, int] | None = None,
        index: int = 0,
    ) -> None:
        """One event; ``position`` and ``index`` say where it was received (trades' ids)."""
        kind = event.get("event_type")
        self.events[kind] += 1
        ts = event.get("timestamp")
        if type(ts) is str:
            try:
                ts = int(ts)
            except ValueError:
                ts = as_int(ts)
        elif type(ts) is not int:
            ts = as_int(ts)
        if kind == "price_change":
            if recv_ms is not None and ts is not None:
                lag = recv_ms - ts  # Polymarket's event time to capture's receive time
                self.source_lag.add(lag)
                self.behind_ms[conn] = lag
                self.changes_by_conn[conn] += 1
                if lag > LATE_MS:  # is the source's lag spread evenly, or on some connections?
                    self.late_by_conn[conn] += 1
            self._price_change(event, ts)
        elif kind == "book":
            # When it was received, not its own timestamp (when the book last changed).
            ts = recv_ms if recv_ms is not None else (self.clock if self.clock is not None else ts)
            self._snapshot(conn, event, ts)
        elif kind == "best_bid_ask":
            self._best_bid_ask(event)
        elif kind == "last_trade_price":
            price, size = to_units(event.get("price")), to_size(event.get("size"))
            self._identical_trades(
                conn, event, derived.event_id(event.get("asset_id"), price, size, ts), recv_ms
            )
            if type(position) is tuple:
                position = f"{position[0]}:{position[1]}"
            where = f"{position}/{index}" if position else None
            self._emit("trade", derived.trade(event, price, size, ts, where))
            self._traded(str(event.get("asset_id")), price, size, ts)
        elif kind == "new_market":
            market = str(event.get("id") or event.get("market"))
            if _first_time(self.new_markets, market):  # sent to every connection; keep one
                self.counts["new_markets_unique"] += 1
                self._emit("lifecycle", derived.lifecycle("new_market", event, ts))
        elif kind == "market_resolved":
            market = str(event.get("id") or event.get("market"))
            if _first_time(self.resolved_markets, market):
                self.counts["resolved_markets_unique"] += 1
                self._emit("lifecycle", derived.lifecycle("market_resolved", event, ts))
        elif kind == "tick_size_change":
            self._emit("lifecycle", derived.lifecycle("tick_size_change", event, ts))
        if ts is not None and (self.clock is None or ts > self.clock):
            self._advance(ts)

    def _traded(self, asset: str, price: int | None, size: float | None, ts: int | None) -> None:
        """Count a trade towards its token's next hourly row, and take its price as the last
        one of both the market's tokens: 40 cents for one outcome is 60 for the other. A trade
        that arrives after its hour's row was written counts in the next one; ``pm.trades`` has
        every trade's own time.

        A snapshot has a last_trade_price too, but it's one number for both tokens, in the
        terms of either (measured, ADR 0020), so it isn't used."""
        if price is None:
            return
        other = self.listed.get(asset, ("", None))[0]
        for token, own in ((asset, price), (other, derived.SCALE - price)):
            track = self.tracks.get(token)
            if track is None:
                continue
            if ts is not None and track.quarter is not None and ts // derived.QUARTER_MS > track.quarter:
                self._write_books_until(track, ts // derived.QUARTER_MS)  # the hour it has left first
            track.last_trade, track.last_trade_ts = own, ts
            if token == asset:
                track.trades += 1
                if size is not None:
                    track.shares += size
                    track.usd += price * size / derived.SCALE

    def _identical_trades(self, conn: str, event: dict[str, Any], content: str, recv_ms: int | None) -> None:
        """Counts trades with the same token, price, size and time as a recent one, and
        where the first came from: same frame, same connection or another one; how far
        apart; whether the two events were byte for byte the same, and if not, which
        fields differed (names only). Measured: all on the same connection, under a second
        apart and identical, which is one event per maker fill; so trades are stored by
        where they were received (see ``derived.trade``), and this stays as a metric."""
        if not event.get("transaction_hash"):
            self.counts["trades.no_transaction_hash"] += 1
        here = (conn, self.counts["frames"], recv_ms or 0, orjson.dumps(event, option=orjson.OPT_SORT_KEYS))
        first = self.recent_trades.get(content)
        if first is None:
            self.recent_trades[content] = here
            if len(self.recent_trades) > RECENT_TRADES:
                del self.recent_trades[next(iter(self.recent_trades))]
            return
        where = "same_frame" if first[:2] == here[:2] else "same_conn" if first[0] == conn else "other_conn"
        self.counts[f"trades.identical.{where}"] += 1
        apart = abs(here[2] - first[2])
        self.counts[
            f"trades.identical.apart_{'lt_1s' if apart < 1_000 else 'lt_1m' if apart < 60_000 else 'ge_1m'}"
        ] += 1
        if first[3] == here[3]:
            self.counts["trades.identical.same_bytes"] += 1
        else:
            before, after = orjson.loads(first[3]), event
            for key in sorted(set(before) | set(after)):
                if before.get(key) != after.get(key):
                    self.counts[f"trades.identical.differs_in.{key}"] += 1

    # --- books -----------------------------------------------------------------------

    def _snapshot(self, conn: str, event: dict[str, Any], ts: int | None) -> None:
        asset = str(event.get("asset_id"))
        market = str(event.get("market"))
        track = self.tracks.get(asset)
        if track is None:
            last_trade = self.listed.get(asset, ("", None))[1]
            track = self.tracks[asset] = Track(market, Book(asset), last_trade=last_trade)
            self.evicted.pop(asset, None)  # subscribed again
        elif ts is not None:
            self._roll(track, ts)
        book, rebuilt = track.book, None
        epoch, seq = _epoch(event.get("epoch")), as_int(event.get("seq"))
        if book.seq is None:
            self.seq["snapshot_first"] += 1
        elif epoch != book.epoch:
            self.seq["snapshot_new_epoch"] += 1
        elif seq is not None and seq > book.seq:
            self.seq["snapshot_ahead"] += 1
        elif seq is not None and seq < book.seq:
            self.seq["snapshot_behind"] += 1
        else:
            self.seq["snapshot_same"] += 1
            if seq == book.seq:
                rebuilt = book.bids, book.asks
        if asset in self.unsynced and epoch == book.epoch and seq is not None and book.seq is not None:
            changed, cut = as_int(event.get("timestamp")), self.cut_ms.get(self.asset_conn.get(asset, ""))
            if changed is not None and cut is not None:
                missed = seq > book.seq and changed < cut - ON_TIME_MS
                self.until_gaps[INCOMPLETE if missed else COMPLETE] += 1
        self.counts["bad_levels"] += book.load(event.get("bids") or [], event.get("asks") or [])
        if rebuilt is not None:
            self.levels[_levels_against(rebuilt, (book.bids, book.asks))] += 1
        book.epoch, book.seq = epoch, seq
        self.asset_conn[asset] = conn
        self.unsynced.discard(asset)
        if ts is not None:
            self._changed_at(ts)
            track.depth_written = False
            self._enter_minute(track, ts // derived.MINUTE_MS)

    def _price_change(self, event: dict[str, Any], ts: int | None) -> None:
        """Nine events in ten, most with one change for each of a market's two tokens. So it's
        written flat: the usual case of every step happens here, and only the rest goes
        through a method."""
        tracks, unsynced = self.tracks, self.unsynced
        minute = ts // derived.MINUTE_MS if ts is not None else None
        # asset -> track, book, best prices before, their sizes before (read only if a change
        # touches them), last change applied
        touched: dict[str, list[Any]] = {}
        in_order = matched = 0
        applied = False
        for change in event.get("price_changes") or ():
            if type(change) is not dict:
                continue
            asset = change.get("asset_id")
            if type(asset) is not str:
                asset = str(asset)
            state = touched.get(asset)
            if state is None:
                track = tracks.get(asset)
                if track is None:
                    self.seq["after_unsubscribe" if asset in self.evicted else "before_snapshot"] += 1
                    continue
                if minute is not None and (track.minute is None or minute > track.minute):
                    self._roll(track, ts)
                book = track.book
                state = touched[asset] = [track, book, book.best_bid, book.best_ask, UNREAD, UNREAD, None]
            else:
                book = state[1]

            seq = change.get("seq")
            if type(seq) is int and book.seq == seq - 1 and change.get("epoch") == book.epoch:
                book.seq = seq  # the next one in order: all but one in 10,000
                in_order += 1
            elif not self._accept(state[0], change, ts):
                continue

            side, text = change.get("side"), change.get("price")
            price = PRICE_UNITS.get(text) if type(text) is str else None
            if price is None:
                price = to_units(text)
            try:
                size = float(change.get("size"))
            except (TypeError, ValueError):
                size = -1.0
            if price is None or not 0 <= size < INFINITY or (side != "BUY" and side != "SELL"):
                self.counts["bad_changes"] += 1
                continue
            if side == "BUY":
                if price == state[2] and state[4] is UNREAD:
                    state[4] = book.bids.get(price)
                book.set_level(True, price, size)
            else:
                if price == state[3] and state[5] is UNREAD:
                    state[5] = book.asks.get(price)
                book.set_level(False, price, size)
            if self.check_entries:
                self._compare(book, change.get("best_bid"), change.get("best_ask"), "change")
            state[6] = change

        for asset, (track, book, bid_before, ask_before, bid_size, ask_size, last) in touched.items():
            if last is None:
                continue
            applied = True
            bid, ask = book.best_bid, book.best_ask
            want_bid, want_ask = last.get("best_bid"), last.get("best_ask")
            if (
                bid is not None
                and ask is not None
                and type(want_bid) is type(want_ask) is str
                and PRICE_UNITS.get(want_bid) == bid
                and PRICE_UNITS.get(want_ask) == ask
                and asset not in unsynced
            ):
                matched += 1
            else:
                self._compare(book, want_bid, want_ask, "message")
            if self.check_bba:
                pending = self.pending_bba.pop(asset, None)
                if pending is not None:
                    self._compare(book, pending[0], pending[1], "bba_next")
            if minute is not None:
                track.depth_written = False
                if minute != track.minute:
                    self._enter_minute(track, minute)
            if bid != bid_before or ask != ask_before:
                self.top_changes["price"] += 1
            elif (bid_size is not UNREAD and book.bids.get(bid) != bid_size) or (
                ask_size is not UNREAD and book.asks.get(ask) != ask_size
            ):
                self.top_changes["size_only"] += 1
            else:
                continue
            self._emit("tob", derived.tob(track.market, book, ts))

        if applied and ts is not None:
            self._changed_at(ts)
        if in_order:
            self.seq["in_order"] += in_order
        if matched:
            self.check[SYNCED_MATCH] += matched

    def _accept(self, track: Track, change: dict[str, Any], ts: int | None) -> bool:
        """The seq check for a change that isn't simply the next one: count what it is, publish
        the gap if updates were missed, and move the book's position on. False if it's older
        than the book: applying it would undo newer state."""
        book, epoch, seq = track.book, _epoch(change.get("epoch")), as_int(change.get("seq"))
        if seq is None:
            self.seq["unparsable"] += 1
            return True
        if epoch != book.epoch:
            self.seq["new_epoch"] += 1
        elif book.seq is None or seq < book.seq:
            self.seq["behind"] += 1
            return False
        elif seq == book.seq + 1:
            self.seq["in_order"] += 1
        elif seq == book.seq:
            self.seq["repeat"] += 1
        else:
            self.seq["gap"] += 1
            self.missing += seq - book.seq - 1
            self._emit("gap", derived.seq_gap(track.market, book.asset, epoch, book.seq + 1, seq - 1, ts))
        book.epoch, book.seq = epoch, seq
        return True

    def _best_bid_ask(self, event: dict[str, Any]) -> None:
        if not self.check_bba:
            return
        track = self.tracks.get(str(event.get("asset_id")))
        if track is None:
            self.check["bba.before_snapshot"] += 1
            return
        self._compare(track.book, event.get("best_bid"), event.get("best_ask"), "bba")
        self.pending_bba[track.book.asset] = (event.get("best_bid"), event.get("best_ask"))

    def _compare(self, book: Book, bid: Any, ask: Any, source: str) -> None:
        want_bid, want_ask = to_units(bid), to_units(ask)
        if book.best_bid is None:
            self.empty_forms[_form("bid", bid)] += 1
        if book.best_ask is None:
            self.empty_forms[_form("ask", ask)] += 1
        bid_ok = book.best_bid == want_bid or (book.best_bid is None and want_bid in BID_EMPTY)
        ask_ok = book.best_ask == want_ask or (book.best_ask is None and want_ask in ASK_EMPTY)
        outcome = (
            "match"
            if bid_ok and ask_ok
            else "ask_differs"
            if bid_ok
            else "bid_differs"
            if ask_ok
            else "both_differ"
        )
        self.check[_CHECK_KEYS[source, book.asset in self.unsynced, outcome]] += 1

    # --- minute and quarter-hour rows --------------------------------------------------

    def _roll(self, track: Track, ts: int) -> None:
        """Before a token's book changes: close any minute or quarter-hour it has left."""
        if track.minute is not None and ts // derived.MINUTE_MS > track.minute:
            self._write_depth(track)
        quarter = ts // derived.QUARTER_MS
        if track.quarter is not None and quarter > track.quarter:
            self._write_books_until(track, quarter)

    def _enter_minute(self, track: Track, minute: int) -> None:
        """A token's book changed in ``minute``, and its last change was in another one. If that
        one is later, this change came late: it counts in the later one, whose row is still to
        be written or is written again, and not in its own, which has been over for a while."""
        if track.minute is None or minute > track.minute:
            track.minute = minute
        if track.quarter is None:
            track.quarter = minute * derived.MINUTE_MS // derived.QUARTER_MS
        if self.swept_minute is None or minute >= self.swept_minute:
            self.active_by_minute.setdefault(minute, set()).add(track.book.asset)

    def _changed_at(self, ts: int) -> None:
        """The span the changes cover, for the summary's rates."""
        if self.first_ms is None or ts < self.first_ms:
            self.first_ms = ts
        if self.last_ms is None or ts > self.last_ms:
            self.last_ms = ts

    def _write_depth(self, track: Track) -> None:
        if not track.depth_written and track.minute is not None:
            self._emit("depth_1m", derived.depth(track.market, track.book, track.minute * derived.MINUTE_MS))
            track.depth_written = True

    def _write_books_until(self, track: Track, quarter: int) -> None:
        """A book row at every quarter-hour boundary the book has crossed, up to ``quarter``,
        and a liquidity row at those on the hour."""
        if track.quarter is None:
            return
        book = track.book
        for boundary in range(track.quarter + 1, quarter + 1):
            at = boundary * derived.QUARTER_MS
            self._emit("book_15m", derived.book_15m(track.market, book, at))
            if boundary % derived.QUARTERS_AN_HOUR == 0:
                self._emit(
                    "liquidity_1h",
                    derived.liquidity_1h(
                        track.market,
                        book,
                        at,
                        synced=self._live_at(book.asset, at),
                        last_trade=track.last_trade,
                        last_trade_ts=track.last_trade_ts,
                        trades=track.trades,
                        shares=track.shares,
                        usd=track.usd,
                    ),
                )
                track.trades, track.shares, track.usd = 0, 0.0, 0.0
        track.quarter = max(track.quarter, quarter)

    def _live_at(self, asset: str, at_ms: int) -> bool:
        """Whether the token's connection was delivering at ``at_ms``. A connection that died
        without a "closed" record only shows as one that went quiet."""
        conn = self.asset_conn.get(asset, "")
        if asset in self.unsynced:  # closed, or open again without this token's snapshot yet
            closed = self.closed_at.get(conn)
            return closed is not None and closed[0] >= at_ms * 1_000_000
        return self.last_recv_ns.get(conn, 0) >= (at_ms - QUIET_MS) * 1_000_000

    def _advance(self, ts: int) -> None:
        """Move the clock on. Past a boundary plus the lateness, sweep: write every row still
        open, each token's before its book changes again (``_roll``) or when its turn comes."""
        self.clock = ts
        if self.sweep:
            self._sweep_on(ts)
        if ts < self.next_sweep_ms:
            return
        settled = ts - self.lateness_ms
        minute, quarter = settled // derived.MINUTE_MS, settled // derived.QUARTER_MS
        self.next_sweep_ms = (minute + 1) * derived.MINUTE_MS + self.lateness_ms
        before = self.swept_minute
        if before is not None and minute <= before:
            return  # just restored, in a minute that was swept already
        self.swept_minute, self.swept_quarter = minute, quarter
        if before is None:
            return
        for done in sorted(m for m in self.active_by_minute if m < minute):
            self.active_counts.append(len(self.active_by_minute.pop(done)))
        self.sweep, self.sweep_done, self.sweep_from = list(self.tracks.values()), 0, ts
        self._sweep_on(ts)

    def _sweep_on(self, ts: int) -> None:
        """Give every token its turn whose turn has come by ``ts``: the first few at once, the
        rest evenly over ``SWEEP_MS``. If the next sweep begins before the last turn (the feed
        was silent for most of a minute), it writes what this one didn't get to."""
        due = SWEEP_AT_ONCE + len(self.sweep) * (ts - self.sweep_from) // SWEEP_MS
        for track in self.sweep[self.sweep_done : due]:
            self._write_due(track)
        self.sweep_done = due
        if due >= len(self.sweep):
            self.sweep = []

    def _write_due(self, track: Track) -> None:
        """A token's rows for the periods that the sweep under way closes."""
        if track.minute is not None and track.minute < self.swept_minute:
            self._write_depth(track)
        self._write_books_until(track, self.swept_quarter)

    def _emit(self, kind: str, row: dict[str, Any]) -> None:
        self.emitted[kind] += 1
        if self.emit_fn is not None:
            self.emit_fn(kind, row)

    # --- output ----------------------------------------------------------------------

    def _late_summary(self) -> dict[str, Any]:
        """How the late price changes spread over connections: the ten with the most, as
        late / all and their share of all late ones."""
        late, total = self.late_by_conn, sum(self.late_by_conn.values())
        top = late.most_common(10)
        return {
            "over_ms": LATE_MS,
            "late": total,
            "of": sum(self.changes_by_conn.values()),
            "connections_with_any": len(late),
            "connections": len(self.changes_by_conn),
            "top": {
                conn: [n, self.changes_by_conn[conn], round(n / total, 3) if total else None]
                for conn, n in top
            },
        }

    def summary(self) -> dict[str, Any]:
        def rate(prefix: str) -> float | None:
            total = sum(v for k, v in self.check.items() if k.startswith(prefix))
            return round(self.check[f"{prefix}.match"] / total, 6) if total else None

        seconds = (self.last_ms - self.first_ms) / 1000 if self.first_ms is not None and self.last_ms else 0
        checked = sum(self.seq[k] for k in ("in_order", "repeat", "gap", "behind"))
        return {
            "counts": dict(
                sorted((self.counts + Counter({f"events.{k}": n for k, n in self.events.items()})).items())
            ),
            "books": len(self.tracks),
            "seq": dict(sorted(self.seq.items())),
            "seq_missing_updates": self.missing,
            "raw_records_missing": self.records_missing,
            "late_price_changes": self._late_summary(),
            "seq_in_order_share": round(self.seq["in_order"] / checked, 6) if checked else None,
            "every_level_check": dict(self.levels),
            "books_until_gaps": dict(self.until_gaps),
            "best_bid_ask_check": dict(sorted(self.check.items())),
            "change_match_rate_synced": rate("change.synced"),
            "message_match_rate_synced": rate("message.synced"),
            "bba_match_rate_synced": rate("bba.synced"),
            "bba_next_change_match_rate_synced": rate("bba_next.synced"),
            "empty_side_forms": dict(self.empty_forms.most_common(10)),
            "top_of_book_changes": dict(self.top_changes),
            "top_of_book_changes_per_second": {k: round(v / seconds, 1) for k, v in self.top_changes.items()}
            if seconds > 0
            else {},
            "tokens_changed_per_minute": _spread(
                [*self.active_counts, *(len(v) for _, v in sorted(self.active_by_minute.items()))]
            ),
            "derived_events": dict(sorted(self.emitted.items())),
            "new_markets_unique": self.counts["new_markets_unique"],
            "resolved_markets_unique": self.counts["resolved_markets_unique"],
        }


def _spread(values: list[int]) -> dict[str, float] | None:
    """Mean and max over full minutes (the first and last are partial and left out)."""
    inner = values[1:-1]
    if not inner:
        return None
    return {"minutes": len(inner), "mean": round(sum(inner) / len(inner), 1), "max": max(inner)}


LATE_MS = 10_000  # a price change received this long after its own timestamp counts as late
LEVELS = ("same", "sizes differ", "levels missing", "levels too many", "other levels")


def _levels_against(ours: tuple[dict[int, float], ...], theirs: tuple[dict[int, float], ...]) -> str:
    """How a rebuilt book compares with Polymarket's own of the same moment, level by level."""
    if ours == theirs:
        return "same"
    missing = any(b.keys() - a.keys() for a, b in zip(ours, theirs, strict=True))
    too_many = any(a.keys() - b.keys() for a, b in zip(ours, theirs, strict=True))
    if missing and too_many:
        return "other levels"
    return "levels missing" if missing else "levels too many" if too_many else "sizes differ"


def _levels(side: Any) -> Any:
    """A book side as saved: {price: size} (version 2) or [[price, size], ...] (version 1)."""
    return side.items() if isinstance(side, dict) else side


_CHECK_KEYS = {
    (source, unsynced, outcome): f"{source}.{'unsynced' if unsynced else 'synced'}.{outcome}"
    for source in ("change", "message", "bba", "bba_next")
    for unsynced in (False, True)
    for outcome in ("match", "ask_differs", "bid_differs", "both_differ")
}
SYNCED_MATCH = _CHECK_KEYS["message", False, "match"]
_FORMS: dict[tuple[str, Any], str] = {}


def _form(side: str, value: Any) -> str:
    """How an empty side was written, as a short label (cached: there are only a few)."""
    try:
        return _FORMS[side, value]
    except KeyError:
        label = f"{side}:{value!r}"[:24]
        if len(_FORMS) < 1_000:
            _FORMS[side, value] = label
        return label
    except TypeError:  # an unhashable value
        return f"{side}:{value!r}"[:24]


def _first_time(recent: dict[str, None], key: str) -> bool:
    """True the first time ``key`` is seen among the newest ``RECENT_MARKETS`` keys."""
    if key in recent:
        return False
    recent[key] = None
    if len(recent) > RECENT_MARKETS:
        del recent[next(iter(recent))]
    return True


def _epoch(value: Any) -> str:
    return "" if value is None else str(value)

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

Derived events (``derived``) go to ``emit``: trades; top-of-book changes, once per
message; depth at the end of each minute in which a token changed; every book every
15 minutes, and every token's liquidity and last trade on the hour; gaps; and market
lifecycle events. Minute, quarter-hour and hourly rows are exact:
a token's row is written just before its first change in a later period (so the book
is still as it was when the period ended), and a sweep driven by the newest event time
writes the rest once ``lateness_ms`` has passed. A late change re-writes its row under
the same id, so the stored row ends up complete.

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
from pmrt.normalize.book import PRICE_UNITS, Book, to_size, to_units
from pmrt.normalize.histogram import LagHistogram

Emit = Callable[[str, dict[str, Any]], None]
RECENT_MARKETS = 50_000  # lifecycle events are de-duplicated against this many recent markets
STATE_VERSION = 2  # of Processor.state(); restore() also reads 1 (levels as [price, size] lists)
QUIET_MS = 60_000  # a connection that delivered nothing for this long before a boundary may be dead
RECENT_TRADES = 20_000  # recent trades kept for the identical-trade metric
MINUTES_KEPT = 7 * 24 * 60  # per-minute activity counts kept for the summary
ASK_EMPTY = {None, 0, 1_000_000}  # how an empty ask side is written: absent, "0" or "1"
BID_EMPTY = {None, 0}


@dataclass(slots=True)
class Track:
    """Per-token bookkeeping for the derived rows."""

    market: str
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
        lateness_ms: int = 5_000,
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
        self.on_bad = on_bad  # (conn, payload, reason) for frames that can't be read
        self.lateness_ms = lateness_ms
        self.books: dict[str, Book] = {}
        self.tracks: dict[str, Track] = {}
        self.asset_conn: dict[str, str] = {}
        self.unsynced: set[str] = set()  # assets whose connection closed since their last snapshot
        self.closed_at: dict[str, tuple[int, str | None]] = {}  # conn -> (closed recv_ns, reason)
        self.last_recv_ns: dict[str, int] = {}  # conn -> newest record's receive time
        self.counts: Counter[str] = Counter()
        self.events: Counter[Any] = Counter()  # by event_type; merged into counts in the summary
        self.seq: Counter[str] = Counter()
        self.missing = 0
        self.check: Counter[str] = Counter()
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
        self.first_ms: int | None = None
        self.last_ms: int | None = None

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
            "clock": self.clock,
            "swept_minute": self.swept_minute,
            "swept_quarter": self.swept_quarter,
            "new_markets": list(self.new_markets),
            "resolved_markets": list(self.resolved_markets),
        }

    def restore(self, state: dict[str, Any]) -> None:
        """Load what ``state()`` saved (after a round trip through JSON)."""
        if state.get("version") not in (1, STATE_VERSION):
            raise ValueError(f"checkpoint state version {state.get('version')}, expected {STATE_VERSION}")
        self.books = {}
        for asset, epoch, seq, bids, asks in state["books"]:
            book = Book(asset)
            book.epoch, book.seq = epoch, seq
            book.bids = {int(price): float(size) for price, size in _levels(bids)}
            book.asks = {int(price): float(size) for price, size in _levels(asks)}
            book.best_bid = max(book.bids, default=None)
            book.best_ask = min(book.asks, default=None)
            self.books[asset] = book
        self.tracks = {
            asset: Track(market, minute, written, quarter)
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
        self.clock, self.swept_minute, self.swept_quarter = (
            state["clock"],
            state["swept_minute"],
            state["swept_quarter"],
        )
        self.new_markets = dict.fromkeys(state["new_markets"])
        self.resolved_markets = dict.fromkeys(state["resolved_markets"])

    # --- input -----------------------------------------------------------------------

    def record(
        self, conn: str, kind: str, payload: bytes, recv_ns: int = 0, position: str | None = None
    ) -> None:
        """One raw record. ``position`` names it in the raw topic (session and number);
        trades take their id from it."""
        if kind == CONTROL:
            self._control(conn, payload, recv_ns)
            self.last_recv_ns[conn] = recv_ns
            return
        if recv_ns:
            self.last_recv_ns[conn] = recv_ns
        self.counts["frames"] += 1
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

    def finish(self) -> None:
        """Write the rows still open (end of a replay or a clean shutdown): each token's
        depth for its last minute, and its book at any quarter-hour boundary it has passed
        without a row yet. A token with a boundary still unwritten hasn't changed since
        (a change writes it first), so its book now is its book at that boundary."""
        quarter = self.clock // derived.QUARTER_MS if self.clock is not None else None
        for asset, track in self.tracks.items():
            self._write_depth(asset, track)
            if quarter is not None:
                self._write_books_until(asset, track, quarter)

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
            self.closed_at[conn] = (recv_ns, control.get("reason"))
            for asset, owner in self.asset_conn.items():
                if owner == conn:
                    self.unsynced.add(asset)
        elif event == "subscribed":
            if conn in self.closed_at:
                closed_ns, reason = self.closed_at.pop(conn)
                self._emit("gap", derived.session_gap(conn, closed_ns, recv_ns, reason))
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
        if track is not None and asset in self.books:
            self._write_depth(asset, track)
            if self.clock is not None:
                self._write_books_until(asset, track, self.clock // derived.QUARTER_MS)
        self.books.pop(asset, None)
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
        position: str | None = None,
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
                self.changes_by_conn[conn] += 1
                if lag > LATE_MS:  # is the source's lag spread evenly, or on some connections?
                    self.late_by_conn[conn] += 1
            self._price_change(conn, event, ts)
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
        if ts is not None:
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
                self._write_books_until(token, track, ts // derived.QUARTER_MS)  # the hour it has left first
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
        book = self.books.get(asset)
        if book is None:
            book = self.books[asset] = Book(asset)
            self.tracks[asset] = Track(market, last_trade=self.listed.get(asset, ("", None))[1])
            self.evicted.pop(asset, None)  # subscribed again
        else:
            self._roll(asset, ts)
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
        self.counts["bad_levels"] += book.load(event.get("bids") or [], event.get("asks") or [])
        book.epoch, book.seq = epoch, seq
        self.asset_conn[asset] = conn
        self.unsynced.discard(asset)
        self._touch(asset, ts)

    def _price_change(self, conn: str, event: dict[str, Any], ts: int | None) -> None:
        # The busiest path (most events, about two entries each), so it's written flat.
        by_asset: dict[Any, list[dict[str, Any]]] = {}
        for change in event.get("price_changes") or ():
            if type(change) is dict:
                asset_id = change.get("asset_id")
                group = by_asset.get(asset_id)
                if group is None:
                    by_asset[asset_id] = [change]
                else:
                    group.append(change)
        books = self.books
        for asset_id, changes in by_asset.items():
            asset = asset_id if type(asset_id) is str else str(asset_id)
            book = books.get(asset)
            if book is None:
                self.seq["after_unsubscribe" if asset in self.evicted else "before_snapshot"] += len(changes)
                continue
            self._roll(asset, ts)
            bids, asks = book.bids, book.asks
            bid_before, ask_before = book.best_bid, book.best_ask
            sizes_before = (bids.get(bid_before), asks.get(ask_before))
            last = None
            for change in changes:
                if self._apply(book, change, ts):
                    last = change
            if last is None:
                continue
            self._compare(book, last.get("best_bid"), last.get("best_ask"), "message", asset)
            if self.check_bba:
                pending = self.pending_bba.pop(asset, None)
                if pending is not None:
                    self._compare(book, pending[0], pending[1], "bba_next", asset)
            self._touch(asset, ts)
            bid_after, ask_after = book.best_bid, book.best_ask
            if bid_after != bid_before or ask_after != ask_before:
                self.top_changes["price"] += 1
            elif (bids.get(bid_after), asks.get(ask_after)) != sizes_before:
                self.top_changes["size_only"] += 1
            else:
                continue
            self._emit("tob", derived.tob(self.tracks[asset].market, book, ts))

    def _apply(self, book: Book, change: dict[str, Any], ts: int | None) -> bool:
        """Apply one entry after the seq check; True if it was applied."""
        epoch = change.get("epoch")
        if type(epoch) is not str:
            epoch = _epoch(epoch)
        seq = change.get("seq")
        if type(seq) is not int:
            seq = as_int(seq)
        if seq is None:
            self.seq["unparsable"] += 1
        elif epoch != book.epoch:
            self.seq["new_epoch"] += 1
        elif book.seq is not None and seq == book.seq + 1:
            self.seq["in_order"] += 1
        elif book.seq is not None and seq == book.seq:
            self.seq["repeat"] += 1
        elif book.seq is not None and seq > book.seq:
            self.seq["gap"] += 1
            self.missing += seq - book.seq - 1
            self._emit(
                "gap",
                derived.seq_gap(self.tracks[book.asset].market, book.asset, epoch, book.seq + 1, seq - 1, ts),
            )
        else:
            self.seq["behind"] += 1
            return False  # older than the book: applying it would undo newer state
        if seq is not None:
            book.epoch, book.seq = epoch, seq
        side, price, size = change.get("side"), change.get("price"), change.get("size")
        price = PRICE_UNITS.get(price) if type(price) is str else None
        if price is None:
            price = to_units(change.get("price"))
        size = to_size(size)
        if price is None or size is None or (side != "BUY" and side != "SELL"):
            self.counts["bad_changes"] += 1
            return False
        book.set_level(side == "BUY", price, size)
        if self.check_entries:
            self._compare(book, change.get("best_bid"), change.get("best_ask"), "change", book.asset)
        return True

    def _best_bid_ask(self, event: dict[str, Any]) -> None:
        if not self.check_bba:
            return
        book = self.books.get(str(event.get("asset_id")))
        if book is None:
            self.check["bba.before_snapshot"] += 1
            return
        self._compare(book, event.get("best_bid"), event.get("best_ask"), "bba", book.asset)
        self.pending_bba[book.asset] = (event.get("best_bid"), event.get("best_ask"))

    def _compare(self, book: Book, bid: Any, ask: Any, source: str, asset: str) -> None:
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
        self.check[_CHECK_KEYS[source, asset in self.unsynced, outcome]] += 1

    # --- minute and quarter-hour rows --------------------------------------------------

    def _roll(self, asset: str, ts: int | None) -> None:
        """Before a token's book changes: close any minute or quarter-hour it has left."""
        if ts is None:
            return
        track = self.tracks[asset]
        if track.minute is not None and ts // derived.MINUTE_MS > track.minute:
            self._write_depth(asset, track)
        quarter = ts // derived.QUARTER_MS
        if track.quarter is not None and quarter > track.quarter:
            self._write_books_until(asset, track, quarter)

    def _touch(self, asset: str, ts: int | None) -> None:
        """After a token's book changed at ``ts``."""
        if ts is None:
            return
        track = self.tracks[asset]
        track.minute = ts // derived.MINUTE_MS
        track.depth_written = False
        if track.quarter is None:
            track.quarter = ts // derived.QUARTER_MS
        if self.first_ms is None or ts < self.first_ms:
            self.first_ms = ts
        if self.last_ms is None or ts > self.last_ms:
            self.last_ms = ts
        if self.swept_minute is None or track.minute >= self.swept_minute:
            self.active_by_minute.setdefault(track.minute, set()).add(asset)

    def _write_depth(self, asset: str, track: Track) -> None:
        if not track.depth_written and track.minute is not None:
            self._emit(
                "depth_1m", derived.depth(track.market, self.books[asset], track.minute * derived.MINUTE_MS)
            )
            track.depth_written = True

    def _write_books_until(self, asset: str, track: Track, quarter: int) -> None:
        """A book row at every quarter-hour boundary the book has crossed, up to ``quarter``,
        and a liquidity row at those on the hour."""
        if track.quarter is None:
            return
        book = self.books[asset]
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
                        synced=self._live_at(asset, at),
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
        """Move the clock; past a boundary plus the lateness, write every row still open."""
        if self.clock is not None and ts <= self.clock:
            return
        self.clock = ts
        settled = ts - self.lateness_ms
        minute, quarter = settled // derived.MINUTE_MS, settled // derived.QUARTER_MS
        if self.swept_minute is None:
            self.swept_minute, self.swept_quarter = minute, quarter
            return
        if minute > self.swept_minute:
            for asset, track in self.tracks.items():
                if track.minute is not None and track.minute < minute:
                    self._write_depth(asset, track)
            for done in sorted(m for m in self.active_by_minute if m < minute):
                self.active_counts.append(len(self.active_by_minute.pop(done)))
            self.swept_minute = minute
        if self.swept_quarter is not None and quarter > self.swept_quarter:
            for asset, track in self.tracks.items():
                self._write_books_until(asset, track, quarter)
            self.swept_quarter = quarter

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
            "books": len(self.books),
            "seq": dict(sorted(self.seq.items())),
            "seq_missing_updates": self.missing,
            "late_price_changes": self._late_summary(),
            "seq_in_order_share": round(self.seq["in_order"] / checked, 6) if checked else None,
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


def _levels(side: Any) -> Any:
    """A book side as saved: {price: size} (version 2) or [[price, size], ...] (version 1)."""
    return side.items() if isinstance(side, dict) else side


_CHECK_KEYS = {
    (source, unsynced, outcome): f"{source}.{'unsynced' if unsynced else 'synced'}.{outcome}"
    for source in ("change", "message", "bba", "bba_next")
    for unsynced in (False, True)
    for outcome in ("match", "ask_differs", "bid_differs", "both_differ")
}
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

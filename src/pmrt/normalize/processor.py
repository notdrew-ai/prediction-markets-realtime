"""Turns raw records into books, and checks every change two ways.

For each token it keeps a book (``Book``), loaded from ``book`` snapshots and updated
by every ``price_change`` entry (``BUY`` sets a bid level, ``SELL`` an ask level, to
the new total size; 0 removes the level). Two independent checks run on every entry:

- **``seq``**, within an ``epoch``: the next number is in order; a jump means updates
  were missed at the source; an older number is skipped rather than applied, since
  it would overwrite newer state.
- **Polymarket's own best bid and ask**, sent with each entry, against the book's.
  Checked after each entry and, separately, after the whole message (the first live
  check matched 99.53% per entry, with every miss mirrored across a market's two
  tokens, which fits values that describe the state after the whole message).

``best_bid_ask`` events are compared with the book as it is when they arrive and,
separately, after the token's next change (live, they almost never matched on
arrival, which fits them being sent just before the change they describe). Capture's control records
mark connection sessions: when a session closes, the books on that connection are
out of date until the next session's snapshots arrive, so changes in between are
counted apart. Derived events (trades, top-of-book changes) go to ``emit``.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable
from typing import Any

import orjson

from pmrt.capture.frames import CONTROL
from pmrt.measure import as_int
from pmrt.normalize.book import Book, to_size, to_units

Emit = Callable[[str, dict[str, Any]], None]
ASK_EMPTY = {None, 0, 1_000_000}  # how an empty ask side may be written: absent, "0" or "1"
BID_EMPTY = {None, 0}


class Processor:
    def __init__(self, emit: Emit | None = None) -> None:
        self.emit = emit
        self.books: dict[str, Book] = {}
        self.asset_conn: dict[str, str] = {}
        self.unsynced: set[str] = set()  # assets whose connection closed since their last snapshot
        self.counts: Counter[str] = Counter()
        self.seq: Counter[str] = Counter()
        self.missing = 0
        self.check: Counter[str] = Counter()
        self.empty_forms: Counter[str] = Counter()  # how empty sides are written, to learn the convention
        self.new_markets: set[str] = set()
        self.resolved_markets: set[str] = set()
        self.pending_bba: dict[str, tuple[Any, Any]] = {}  # asset -> best_bid_ask waiting for its change
        # Sizing the derived data: how often the top of book moves, and how many tokens
        # change in a minute (event time).
        self.top_changes: Counter[str] = Counter()
        self.active_by_minute: dict[int, set[str]] = {}
        self.first_ms: int | None = None
        self.last_ms: int | None = None

    # --- input -----------------------------------------------------------------------

    def record(self, conn: str, kind: str, payload: bytes) -> None:
        if kind == CONTROL:
            self._control(conn, payload)
            return
        self.counts["frames"] += 1
        try:
            data = orjson.loads(payload)
        except orjson.JSONDecodeError:
            self.counts["unparsable_frames"] += 1
            return
        for event in data if isinstance(data, list) else [data]:
            if isinstance(event, dict):
                self._event(conn, event)
            else:
                self.counts["non_object_events"] += 1

    def _control(self, conn: str, payload: bytes) -> None:
        try:
            event = orjson.loads(payload).get("event")
        except (orjson.JSONDecodeError, AttributeError):
            self.counts["bad_control_records"] += 1
            return
        self.counts[f"control.{event}"] += 1
        if event == "closed":
            for asset, owner in self.asset_conn.items():
                if owner == conn:
                    self.unsynced.add(asset)

    def _event(self, conn: str, event: dict[str, Any]) -> None:
        kind = event.get("event_type")
        self.counts[f"events.{kind}"] += 1
        if kind == "price_change":
            last: dict[str, dict[str, Any]] = {}
            for change in event.get("price_changes") or []:
                if isinstance(change, dict) and self._change(conn, change, event):
                    last[str(change.get("asset_id"))] = change
            for asset, change in last.items():  # the state after the whole message
                book = self.books[asset]
                self._compare(book, change.get("best_bid"), change.get("best_ask"), "message", asset)
                pending = self.pending_bba.pop(asset, None)
                if pending is not None:
                    self._compare(book, pending[0], pending[1], "bba_next", asset)
        elif kind == "book":
            self._snapshot(conn, event)
        elif kind == "best_bid_ask":
            self._best_bid_ask(event)
        elif kind == "last_trade_price":
            self._trade(event)
        elif kind == "new_market":
            self.new_markets.add(str(event.get("id") or event.get("market")))
        elif kind == "market_resolved":
            self.resolved_markets.add(str(event.get("id") or event.get("market")))

    # --- books -----------------------------------------------------------------------

    def _snapshot(self, conn: str, event: dict[str, Any]) -> None:
        asset = str(event.get("asset_id"))
        book = self.books.get(asset)
        if book is None:
            book = self.books[asset] = Book(asset)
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

    def _change(self, conn: str, change: dict[str, Any], event: dict[str, Any]) -> bool:
        """Apply one entry; True if it changed the book."""
        asset = str(change.get("asset_id"))
        book = self.books.get(asset)
        if book is None:
            self.seq["before_snapshot"] += 1
            return False
        epoch, seq = _epoch(change.get("epoch")), as_int(change.get("seq"))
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
        else:
            self.seq["behind"] += 1
            return False  # older than the book: applying it would undo newer state
        if seq is not None:
            book.epoch, book.seq = epoch, seq

        side, price, size = change.get("side"), to_units(change.get("price")), to_size(change.get("size"))
        if side not in ("BUY", "SELL") or price is None or size is None:
            self.counts["bad_changes"] += 1
            return False
        before = (book.best_bid, book.best_ask)
        sizes_before = book.top_sizes()
        book.set_level(side == "BUY", price, size)
        self._activity(asset, event.get("timestamp"))
        if (book.best_bid, book.best_ask) != before:
            self.top_changes["price"] += 1
        elif book.top_sizes() != sizes_before:
            self.top_changes["size_only"] += 1
        self._compare(book, change.get("best_bid"), change.get("best_ask"), "change", asset)
        if (book.best_bid, book.best_ask) != before and self.emit is not None:
            self.emit(
                "tob",
                {
                    "asset_id": asset,
                    "market": event.get("market"),
                    "timestamp": event.get("timestamp"),
                    "epoch": epoch,
                    "seq": seq,
                    "best_bid": book.best_bid,
                    "best_ask": book.best_ask,
                },
            )
        return True

    def _activity(self, asset: str, timestamp: Any) -> None:
        ms = as_int(timestamp)
        if ms is None:
            return
        self.first_ms = ms if self.first_ms is None else min(self.first_ms, ms)
        self.last_ms = ms if self.last_ms is None else max(self.last_ms, ms)
        self.active_by_minute.setdefault(ms // 60_000, set()).add(asset)

    def _best_bid_ask(self, event: dict[str, Any]) -> None:
        book = self.books.get(str(event.get("asset_id")))
        if book is None:
            self.check["bba.before_snapshot"] += 1
            return
        self._compare(book, event.get("best_bid"), event.get("best_ask"), "bba", book.asset)
        self.pending_bba[book.asset] = (event.get("best_bid"), event.get("best_ask"))

    def _compare(self, book: Book, bid: Any, ask: Any, source: str, asset: str) -> None:
        want_bid, want_ask = to_units(bid), to_units(ask)
        if book.best_bid is None:
            self.empty_forms[f"bid:{bid!r}"[:24]] += 1
        if book.best_ask is None:
            self.empty_forms[f"ask:{ask!r}"[:24]] += 1
        bid_ok = book.best_bid == want_bid or (book.best_bid is None and want_bid in BID_EMPTY)
        ask_ok = book.best_ask == want_ask or (book.best_ask is None and want_ask in ASK_EMPTY)
        state = "unsynced" if asset in self.unsynced else "synced"
        if bid_ok and ask_ok:
            self.check[f"{source}.{state}.match"] += 1
        elif bid_ok:
            self.check[f"{source}.{state}.ask_differs"] += 1
        elif ask_ok:
            self.check[f"{source}.{state}.bid_differs"] += 1
        else:
            self.check[f"{source}.{state}.both_differ"] += 1

    def _trade(self, event: dict[str, Any]) -> None:
        if self.emit is not None:
            self.emit(
                "trade",
                {
                    "asset_id": event.get("asset_id"),
                    "market": event.get("market"),
                    "timestamp": event.get("timestamp"),
                    "price": event.get("price"),
                    "size": event.get("size"),
                    "side": event.get("side"),
                    "transaction_hash": event.get("transaction_hash"),
                },
            )

    # --- output ----------------------------------------------------------------------

    def summary(self) -> dict[str, Any]:
        def rate(prefix: str) -> float | None:
            total = sum(v for k, v in self.check.items() if k.startswith(prefix))
            return round(self.check[f"{prefix}.match"] / total, 6) if total else None

        checked = sum(self.seq[k] for k in ("in_order", "repeat", "gap", "behind"))
        return {
            "counts": dict(sorted(self.counts.items())),
            "books": len(self.books),
            "seq": dict(sorted(self.seq.items())),
            "seq_missing_updates": self.missing,
            "seq_in_order_share": round(self.seq["in_order"] / checked, 6) if checked else None,
            "best_bid_ask_check": dict(sorted(self.check.items())),
            "change_match_rate_synced": rate("change.synced"),
            "message_match_rate_synced": rate("message.synced"),
            "bba_match_rate_synced": rate("bba.synced"),
            "bba_next_change_match_rate_synced": rate("bba_next.synced"),
            "empty_side_forms": dict(self.empty_forms.most_common(10)),
            "top_of_book_changes": dict(self.top_changes),
            "top_of_book_changes_per_second": {
                k: round(v / ((self.last_ms - self.first_ms) / 1000), 1) for k, v in self.top_changes.items()
            }
            if self.first_ms is not None and self.last_ms is not None and self.last_ms > self.first_ms
            else {},
            "tokens_changed_per_minute": _spread([len(v) for v in self.active_by_minute.values()]),
            "new_markets_unique": len(self.new_markets),
            "resolved_markets_unique": len(self.resolved_markets),
        }


def _spread(values: list[int]) -> dict[str, float] | None:
    """Mean and max over full minutes (the first and last are partial and left out)."""
    inner = values[1:-1]
    if not inner:
        return None
    return {"minutes": len(inner), "mean": round(sum(inner) / len(inner), 1), "max": max(inner)}


def _epoch(value: Any) -> str:
    return "" if value is None else str(value)

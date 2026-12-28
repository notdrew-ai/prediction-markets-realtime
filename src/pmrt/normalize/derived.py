"""The derived events the normalizer publishes, one builder per topic.

Every event has an ``id`` computed from its content, so the same fact produced twice
(a replay, a redelivery, a late correction) has the same id and is stored once.
Prices are integer millionths, sizes are shares, times are milliseconds since the Unix
epoch from Polymarket's own timestamps. Each topic is keyed by market, so both tokens
of a market stay in order on one partition.
"""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from typing import Any

import orjson

from pmrt.normalize.book import SCALE, Book, to_size, to_units

TOPICS = {
    "trade": "pm.trades.v1",
    "tob": "pm.tob.v1",
    "depth_1m": "pm.depth_1m.v1",
    "book_15m": "pm.books_15m.v1",
    "liquidity_1h": "pm.liquidity_1h.v1",
    "coverage_1m": "pm.coverage_1m.v1",
    "gap": "pm.gaps.v1",
    "lifecycle": "pm.lifecycle.v1",
    "outcome": "pm.outcomes.v1",
}
# The rows that sum up a minute, a quarter hour or an hour. They come by the thousand, right
# after it's over, and no one is waiting for them.
ROLLUPS = frozenset({"depth_1m", "book_15m", "liquidity_1h", "coverage_1m"})
MINUTE_MS = 60_000
QUARTER_MS = 15 * MINUTE_MS
QUARTERS_AN_HOUR = 4
BOOK_LEVELS = 50  # levels per side kept in the 15-minute books
CENT = SCALE // 100
LATE_UPDATE_MS = 5_000  # an update that came more than this after Polymarket's own time on it was late


def event_id(*parts: Any) -> str:
    """A stable 128-bit id for a fact, from the values that identify it."""
    text = "\x1f".join("" if p is None else str(p) for p in parts)
    return hashlib.blake2b(text.encode(), digest_size=16).hexdigest()


def iso_ms(text: Any) -> int | None:
    """Milliseconds since the epoch from an ISO date or time ("2026-12-31T12:00:00Z",
    with or without fractions; a bare date is midnight UTC), or None."""
    if not isinstance(text, str) or not text:
        return None
    try:
        when = datetime.fromisoformat(text)
    except ValueError:
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return int(when.timestamp() * 1000)


def outcome(
    asset: str, index: int, name: str | None, market: dict[str, Any], listed_ms: int
) -> dict[str, Any]:
    """One outcome token and what its market is called, from capture's listing. One row
    per token: a later listing of the same token replaces it (its id doesn't change)."""
    return {
        "id": event_id("outcome", asset),
        "asset_id": asset,
        "market": market.get("condition_id") or "",
        "market_id": str(market.get("id") or ""),
        "outcome": name,
        "outcome_index": index,
        "question": market.get("question"),
        "event": market.get("event"),
        "group_title": market.get("group"),
        "slug": market.get("slug"),
        "category": market.get("category") or "unknown",
        "kind": market.get("kind"),
        "start_ts": iso_ms(market.get("start")),
        "end_ts": iso_ms(market.get("end")),
        "listed_ts": listed_ms,
    }


def top(book: Book) -> tuple[int | None, float | None, int | None, float | None]:
    bid_size, ask_size = book.top_sizes()
    return book.best_bid, bid_size, book.best_ask, ask_size


def tob(market: str, book: Book, ts: int | None) -> dict[str, Any]:
    bid, bid_size, ask, ask_size = top(book)
    epoch, seq = "" if book.epoch is None else book.epoch, "" if book.seq is None else book.seq
    # event_id's text, written out: this is the most common row by far
    text = f"tob\x1f{book.asset}\x1f{epoch}\x1f{seq}\x1f{'' if ts is None else ts}"
    return {
        # ts too: every column of the table's sorting key follows from the id, so one id
        # can never be stored as two rows
        "id": hashlib.blake2b(text.encode(), digest_size=16).hexdigest(),
        "market": market,
        "asset_id": book.asset,
        "ts": ts,
        "epoch": book.epoch,
        "seq": book.seq,
        "bid": bid,
        "bid_size": bid_size,
        "ask": ask,
        "ask_size": ask_size,
    }


def trade(
    event: dict[str, Any], price: int | None, size: float | None, ts: int | None, position: str | None = None
) -> dict[str, Any]:
    """A trade's id is where it was received (``position``: the raw record's session and
    number, and its place in the frame), not its content. The events carry no fill id
    and, measured, no transaction hash, and one match sends a byte-identical event per
    maker fill of the same size, so content would merge real fills. A replay of the
    raw topic gives the same positions, so it is still stored once."""
    asset, side, tx = str(event.get("asset_id")), event.get("side"), event.get("transaction_hash")
    return {
        "id": event_id("trade", asset, position)
        if position
        else event_id("trade", asset, tx, price, size, side, ts),
        "market": str(event.get("market")),
        "asset_id": asset,
        "ts": ts,
        "price": price,
        "size": size,
        "side": side,
        "fee_rate_bps": event.get("fee_rate_bps"),
        "tx_hash": tx,
    }


def _near(levels: dict[int, float], mid: int, side: int) -> tuple[float, float, float, float]:
    """Size within 1, 5 and 10 cents of the mid on one side (``side``: 1 below it, -1 above),
    and the dollars within 5. One pass over the levels: this runs for every token that
    changed, every minute."""
    one = five = ten = dollars = 0.0
    for price, size in levels.items():
        away = (mid - price) * side
        if 0 <= away <= 10 * CENT:
            ten += size
            if away <= 5 * CENT:
                five += size
                dollars += price * size
                if away <= CENT:
                    one += size
    return one, five, ten, dollars / SCALE


def _liquidity(book: Book) -> dict[str, Any]:
    """Best prices, spread and size near the mid; null where a side is empty."""
    bid, bid_size, ask, ask_size = top(book)
    mid = spread = None
    bids = asks = (None, None, None, None)
    if bid is not None and ask is not None:
        mid, spread = (bid + ask) // 2, ask - bid
        bids, asks = _near(book.bids, mid, 1), _near(book.asks, mid, -1)
    return {
        "bid": bid,
        "bid_size": bid_size,
        "ask": ask,
        "ask_size": ask_size,
        "bid_levels": len(book.bids),
        "ask_levels": len(book.asks),
        "mid": mid,
        "spread": spread,
        "bid_depth_1c": bids[0],
        "ask_depth_1c": asks[0],
        "bid_depth_5c": bids[1],
        "ask_depth_5c": asks[1],
        "bid_depth_10c": bids[2],
        "ask_depth_10c": asks[2],
        "bid_notional_5c": bids[3],
        "ask_notional_5c": asks[3],
    }


def depth(market: str, book: Book, minute: int) -> dict[str, Any]:
    """The book at the end of a minute: best prices, spread and size near the mid."""
    return {
        "id": event_id("depth_1m", book.asset, minute),
        "market": market,
        "asset_id": book.asset,
        "minute": minute,
        **_liquidity(book),
    }


def liquidity_1h(
    market: str,
    book: Book,
    at: int,
    *,
    synced: bool,
    last_trade: int | None,
    last_trade_ts: int | None,
    trades: int,
    shares: float,
    usd: float,
) -> dict[str, Any]:
    """The book on the hour, for every token, changed or not, plus the price its market last
    traded at, in this token's terms, and this token's trades since the row before.
    ``last_trade_ts`` is None while that price is still the listing's (no trade seen yet).
    ``synced`` is false when the token's connection was down at ``at``, so the book may have
    moved without us."""
    return {
        "id": event_id("liquidity_1h", book.asset, at),
        "market": market,
        "asset_id": book.asset,
        "at": at,
        "synced": synced,
        **_liquidity(book),
        "last_trade": last_trade,
        "last_trade_ts": last_trade_ts,
        "trades": trades,
        "volume": round(shares, 6),
        "volume_usd": round(usd, 6),
    }


def coverage_1m(
    lane: int,
    minute: int,
    frames: int,
    updates: int = 0,
    updates_late: int = 0,
    books: int = 0,
    unsynced: int = 0,
    connections: int = 0,
) -> dict[str, Any]:
    """What one lane's capture delivered in a minute, by receive time: its frames, how many price
    changes they were and how many of those came late; and at the end of it, its books, how many of
    them were out of date, and the connections they're on. No row: no frames that minute."""
    return {
        "id": event_id("coverage_1m", lane, minute),
        "lane": lane,
        "minute": minute,
        "frames": frames,
        "updates": updates,
        "updates_late": updates_late,
        "books": books,
        "books_unsynced": unsynced,
        "connections": connections,
    }


def book_15m(market: str, book: Book, at: int) -> dict[str, Any]:
    levels = book.depth(BOOK_LEVELS)
    return {
        "id": event_id("book_15m", book.asset, at),
        "market": market,
        "asset_id": book.asset,
        "at": at,
        "epoch": book.epoch,
        "seq": book.seq,
        "bids": [[p, s] for p, s in levels["bids"]],
        "asks": [[p, s] for p, s in levels["asks"]],
        "bid_levels": len(book.bids),
        "ask_levels": len(book.asks),
    }


def seq_gap(market: str, asset: str, epoch: str, first: int, last: int, ts: int | None) -> dict[str, Any]:
    return {
        "id": event_id("gap", "seq", asset, epoch, first),
        "kind": "seq",
        "market": market,
        "asset_id": asset,
        "epoch": epoch,
        "first_missing_seq": first,
        "last_missing_seq": last,
        "missing": last - first + 1,
        "ts": ts,
    }


def session_gap(conn: str, last_ns: int, reopened_ns: int, reason: str | None) -> dict[str, Any]:
    """From the time the last thing a connection received was sent until it was subscribed again."""
    return {
        "id": event_id("gap", "session", conn, last_ns),
        "kind": "session",
        "market": None,
        "conn": conn,
        "from_ns": last_ns,
        "to_ns": reopened_ns,
        "seconds": round((reopened_ns - last_ns) / 1e9, 3),
        "reason": reason,
    }


def _as_list(value: Any) -> list[str] | None:
    """A list of strings, from a list or a JSON-encoded list (Gamma sends some that way)."""
    if value is None:
        return None
    if isinstance(value, str):
        try:
            value = orjson.loads(value)
        except orjson.JSONDecodeError:
            return [value]
    return [str(v) for v in value] if isinstance(value, list) else [str(value)]


def market_closed(market: Any) -> dict[str, Any] | None:
    """What a share of each of a market's outcomes paid, as Gamma lists it once the market is
    resolved (``pmrt.capture.results``), and what the market had traded in all. An outcome won if it
    paid a whole dollar. On a match that was called off none did: each pays what it last traded at.
    None if the record isn't usable."""
    try:
        tokens, names, paid = market["tokens"], market["outcomes"], [to_units(p) for p in market["paid"]]
        condition = market["condition_id"]
    except (KeyError, TypeError):
        return None
    if not condition or None in paid or not len(tokens) == len(names) == len(paid) > 0:
        return None
    won = paid.index(SCALE) if SCALE in paid else None
    return {
        "id": event_id("lifecycle", "market_closed", condition),
        "kind": "market_closed",
        "market": condition,
        "ts": iso_ms(market.get("closed")),
        "assets_ids": tokens,
        "outcomes": names,
        "winning_asset_id": None if won is None else tokens[won],
        "winning_outcome": None if won is None else names[won],
        "payouts": paid,
        "volume_usd": to_size(market.get("volume")),
    }


def lifecycle(kind: str, event: dict[str, Any], ts: int | None) -> dict[str, Any]:
    market = str(event.get("market") or event.get("id"))
    row: dict[str, Any] = {"kind": kind, "market": market, "ts": ts}
    if kind == "new_market":
        row |= {
            "id": event_id("lifecycle", kind, market),
            "slug": event.get("slug"),
            "question": event.get("question"),
            "assets_ids": _as_list(event.get("assets_ids") or event.get("clob_token_ids")),
            "outcomes": _as_list(event.get("outcomes")),
        }
    elif kind == "market_resolved":
        row |= {
            "id": event_id("lifecycle", kind, market),
            "winning_asset_id": event.get("winning_asset_id"),
            "winning_outcome": event.get("winning_outcome"),
        }
    else:  # tick_size_change
        asset = str(event.get("asset_id"))
        row |= {
            "id": event_id("lifecycle", kind, asset, ts, event.get("new_tick_size")),
            "asset_id": asset,
            "old_tick_size": event.get("old_tick_size"),
            "new_tick_size": event.get("new_tick_size"),
        }
    return row

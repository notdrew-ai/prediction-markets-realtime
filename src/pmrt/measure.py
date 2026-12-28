"""Measure Polymarket's public market WebSocket before building on it.

Read-only. Lists every open market with at least ``--volume-min`` USD of lifetime
volume (the same universe as the Prediction Markets Pipeline), subscribes to all of
their outcome tokens across several connections, listens for a fixed time, and
writes one aggregate summary: volume, message sizes, latency, per-connection
limits and storage growth. No raw messages are kept or written.

Source docs (checked 2026-12-17):
- Market channel: wss://ws-subscriptions-clob.polymarket.com/ws/market. Public, no
  auth. Subscribe with {"assets_ids": [...], "type": "market",
  "custom_feature_enabled": true}; send the text "PING" every 10 s and the server
  answers "PONG". No limit on asset ids per connection is documented; some
  third-party clients cap it at 500 (polyoxide-clob) or 100 (poly-websockets), so
  the probes below test it.
- Gamma listings: GET https://gamma-api.polymarket.com/markets/keyset, ``limit`` <= 100,
  keyset pagination (``next_cursor`` -> ``after_cursor``).

Also tracked: the undocumented ``seq``/``epoch`` fields seen on the first run (are they
contiguous per token?), traffic by market size, bytes on the wire (from /proc/net/dev)
with or without permessage-deflate, and the CPU this process needs.

Run: ``uv run python -m pmrt.measure --minutes 30 --out out/summary.json``
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import math
import random
import re
import resource
import socket
import struct
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import orjson
import websockets
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake, InvalidStatus

log = logging.getLogger("pmrt.measure")

WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
GAMMA_URL = "https://gamma-api.polymarket.com"
MARKETS_PATH = "/markets/keyset"
USER_AGENT = "prediction-markets-realtime-measure/0.1 (personal portfolio project)"

HEARTBEAT_S = 10.0  # documented: send "PING" every 10 seconds
SNAPSHOT_WINDOW_S = 60.0  # traffic in the first minute after a subscribe counts as its burst
LATENCY_TYPES = frozenset({"price_change", "last_trade_price", "best_bid_ask", "tick_size_change"})
ASSET_EVENT_TYPES = frozenset({"book", "last_trade_price", "best_bid_ask", "tick_size_change"})
KNOWN_TYPES = ASSET_EVENT_TYPES | {"price_change", "new_market", "market_resolved"}


# --------------------------------------------------------------------------------------
# Small helpers
# --------------------------------------------------------------------------------------


class Reservoir:
    """Fixed-size uniform sample of a stream (Vitter's algorithm R), for percentiles."""

    def __init__(self, cap: int, rng: random.Random) -> None:
        self.cap = cap
        self.seen = 0
        self.values: list[float] = []
        self._rng = rng

    def add(self, value: float) -> None:
        self.seen += 1
        if len(self.values) < self.cap:
            self.values.append(value)
        else:
            slot = self._rng.randrange(self.seen)
            if slot < self.cap:
                self.values[slot] = value


def percentiles(values: Iterable[float], qs: Sequence[float] = (50, 95, 99)) -> dict[str, float]:
    """Nearest-rank percentiles plus min, max and mean. Empty input gives {}."""
    data = sorted(values)
    if not data:
        return {}
    out: dict[str, float] = {"min": data[0], "max": data[-1], "mean": sum(data) / len(data)}
    for q in qs:
        rank = max(1, math.ceil(q / 100 * len(data)))
        out[f"p{q:g}"] = data[rank - 1]
    return {k: round(v, 3) for k, v in out.items()}


def text_size(text: str) -> int:
    """UTF-8 size of a message without encoding ASCII text (almost every frame)."""
    return len(text) if text.isascii() else len(text.encode("utf-8"))


def sntp_offset_ms(host: str = "time.google.com", timeout_s: float = 3.0) -> float | None:
    """Clock offset (server minus local, ms) from one SNTP exchange; None if unreachable.

    Latency below is local receive time minus Polymarket's event timestamp, so a
    skewed local clock would shift every number. This measures the skew.
    """
    ntp_epoch_delta = 2_208_988_800  # seconds from 1900-01-01 to 1970-01-01
    request = b"\x1b" + 47 * b"\0"  # LI=0, version 3, mode 3 (client)
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(timeout_s)
            sent = time.time()
            sock.sendto(request, (host, 123))
            data, _ = sock.recvfrom(48)
            received = time.time()
    except OSError:
        return None
    if len(data) < 48:
        return None

    def ntp_time(raw: bytes) -> float:
        seconds, fraction = struct.unpack("!II", raw)
        return seconds - ntp_epoch_delta + fraction / 2**32

    server_received = ntp_time(data[32:40])
    server_sent = ntp_time(data[40:48])
    return round(((server_received - sent) + (server_sent - received)) / 2 * 1000, 1)


def rx_bytes() -> int | None:
    """Bytes received on every non-loopback interface (Linux /proc/net/dev), or None."""
    try:
        lines = Path("/proc/net/dev").read_text().splitlines()[2:]
    except OSError:
        return None
    total = 0
    for line in lines:
        name, _, data = line.partition(":")
        if name.strip() != "lo" and data.split():
            total += int(data.split()[0])
    return total


# --------------------------------------------------------------------------------------
# The subscription universe (Gamma)
# --------------------------------------------------------------------------------------

JsonGetter = Callable[[str, dict[str, Any]], Any]


def http_get_json(
    url: str,
    params: dict[str, Any],
    *,
    user_agent: str = USER_AGENT,
    timeout_s: float = 30.0,
    attempts: int = 5,
    sleep: Callable[[float], None] = time.sleep,
) -> Any:
    """GET a JSON document, retrying 429/5xx and network errors with backoff."""
    query = urllib.parse.urlencode(params, doseq=True)
    request = urllib.request.Request(  # noqa: S310 (https URL built from constants)
        f"{url}?{query}", headers={"User-Agent": user_agent, "Accept": "application/json"}
    )
    for attempt in range(1, attempts + 1):
        try:
            with urllib.request.urlopen(request, timeout=timeout_s) as response:  # noqa: S310
                return json.load(response)
        except urllib.error.HTTPError as exc:
            if exc.code not in {429, 500, 502, 503, 504} or attempt == attempts:
                raise
            log.warning("GET %s -> HTTP %s, retry %d", url, exc.code, attempt)
        except (urllib.error.URLError, TimeoutError) as exc:
            if attempt == attempts:
                raise
            log.warning("GET %s failed (%s), retry %d", url, exc, attempt)
        sleep(min(30.0, 2.0**attempt) + random.random())  # noqa: S311 (jitter, not crypto)
    raise AssertionError("unreachable")


def market_category(market: dict[str, Any]) -> str:
    """First word of the parent event's slug (nba, epl, ucl...), the pipeline's rough category."""
    events = market.get("events") or []
    slug = (events[0].get("slug") if events and isinstance(events[0], dict) else None) or (
        market.get("slug") or ""
    )
    return slug.split("-", 1)[0] or "unknown"


def market_tokens(market: dict[str, Any]) -> list[str]:
    """Outcome token ids for a market that has an order book; [] otherwise.

    ``clobTokenIds`` is a JSON array encoded as text, e.g. '["123...", "456..."]'.
    """
    if market.get("enableOrderBook") is False:
        return []
    raw = market.get("clobTokenIds")
    if not isinstance(raw, str) or not raw:
        return []
    try:
        tokens = json.loads(raw)
    except ValueError:
        return []
    return [str(t) for t in tokens if t] if isinstance(tokens, list) else []


def market_info(market: dict[str, Any], tokens: list[str]) -> dict[str, Any]:
    """What a market is called, to show next to its tokens: the question, each token's
    outcome name (in token order; None where Gamma's lists don't line up), the parent
    event's title, the group label inside a multi-market event, what a market about a game asks
    (its kind: "moneyline", "totals", ...), when it was listed, and the scheduled end.
    Text as Gamma sends it. Volume is left out on purpose: it changes on every listing."""
    events = market.get("events") or []
    event = events[0] if events and isinstance(events[0], dict) else {}
    try:
        outcomes = json.loads(market.get("outcomes") or "[]")
    except (TypeError, ValueError):
        outcomes = []
    if not isinstance(outcomes, list) or len(outcomes) != len(tokens):
        outcomes = [None] * len(tokens)
    return {
        "condition_id": market.get("conditionId"),
        "question": market.get("question"),
        "slug": market.get("slug"),
        "event": event.get("title"),
        "group": market.get("groupItemTitle") or None,
        "category": market_category(market),
        "tokens": tokens,
        "outcomes": [None if o is None else str(o) for o in outcomes],
        "kind": market.get("sportsMarketType") or None,
        "start": market.get("startDate"),
        "end": market.get("endDate"),
    }


@dataclass
class Universe:
    tokens: list[str]  # ordered by market volume, busiest first
    token_category: dict[str, str]
    token_market: dict[str, str]
    market_slug: dict[str, str]
    token_volume: dict[str, float] = field(default_factory=dict)
    market_info: dict[str, dict[str, Any]] = field(default_factory=dict)  # market id -> market_info()
    last_price: dict[str, Any] = field(default_factory=dict)  # market id -> Gamma's lastTradePrice
    markets_listed: int = 0
    markets_used: int = 0
    markets_without_book: int = 0
    pages: int = 0
    seconds: float = 0.0


def market_pages(
    filters: dict[str, Any],
    get_json: JsonGetter | None = None,
    *,
    base_url: str = GAMMA_URL,
    page_pause_s: float = 0.25,
    sleep: Callable[[float], None] = time.sleep,
) -> Iterator[list[dict[str, Any]]]:
    """The open markets Gamma lists for these filters, page by page."""
    getter: JsonGetter = get_json or (lambda url, params: http_get_json(url, params))
    params: dict[str, Any] = {"limit": 100, "closed": "false", **filters}
    cursor: str | None = None
    seen_cursors: set[str] = set()
    while True:
        page_params = params if cursor is None else {**params, "after_cursor": cursor}
        body = getter(f"{base_url}{MARKETS_PATH}", page_params)
        if not isinstance(body, dict):
            raise TypeError(f"Expected a JSON object from {MARKETS_PATH}, got {type(body).__name__}")
        markets = body.get("markets") or []
        yield markets
        cursor = body.get("next_cursor")
        if not cursor or not markets:
            return
        if cursor in seen_cursors:
            raise RuntimeError(f"Pagination cursor repeated: {cursor!r}")
        seen_cursors.add(cursor)
        sleep(page_pause_s)


def fetch_universe(
    volume_min: float,
    *,
    get_json: JsonGetter | None = None,
    base_url: str = GAMMA_URL,
    page_pause_s: float = 0.25,
    max_markets: int | None = None,
    also: Sequence[dict[str, Any]] = (),
    sleep: Callable[[float], None] = time.sleep,
) -> Universe:
    """List open markets with >= volume_min lifetime volume and collect their tokens.

    ``also``: more listings to add, each a set of Gamma's filters, whatever their markets'
    volume. A capped listing (``max_markets``, for tests) leaves them out."""
    started = time.monotonic()
    rows: list[tuple[float, str, list[str], str, str, dict[str, Any], Any]] = []
    universe = Universe(tokens=[], token_category={}, token_market={}, market_slug={})
    listed: set[str] = set()  # a market can be in more than one listing
    for filters in ({"volume_num_min": volume_min}, *(also if max_markets is None else ())):
        for markets in market_pages(
            filters, get_json, base_url=base_url, page_pause_s=page_pause_s, sleep=sleep
        ):
            universe.pages += 1
            for market in markets:
                market_id = str(market.get("id"))
                if market_id in listed:
                    continue
                listed.add(market_id)
                universe.markets_listed += 1
                tokens = market_tokens(market)
                if not tokens:
                    universe.markets_without_book += 1
                    continue
                volume = float(market.get("volumeNum") or market.get("volume") or 0)
                rows.append(
                    (
                        volume,
                        market_id,
                        tokens,
                        market_category(market),
                        market.get("slug") or "",
                        market_info(market, tokens),
                        market.get("lastTradePrice"),
                    )
                )
            if max_markets is not None and len(rows) >= max_markets:
                break

    rows.sort(key=lambda row: row[0], reverse=True)
    if max_markets is not None:
        rows = rows[:max_markets]
    seen_tokens: set[str] = set()
    for volume, market_id, tokens, category, slug, info, last_price in rows:
        universe.markets_used += 1
        universe.market_slug[market_id] = slug
        universe.market_info[market_id] = info
        universe.last_price[market_id] = last_price
        for token in tokens:
            if token in seen_tokens:
                continue
            seen_tokens.add(token)
            universe.tokens.append(token)
            universe.token_category[token] = category
            universe.token_market[token] = market_id
            universe.token_volume[token] = volume
    universe.seconds = round(time.monotonic() - started, 1)
    return universe


def assign_shards(tokens: Sequence[str], shard_size: int) -> list[list[str]]:
    """Split tokens into connections of at most shard_size, dealing them round-robin.

    Tokens arrive busiest first, so dealing them out like cards gives every
    connection a similar mix of busy and quiet tokens instead of one hot connection.
    """
    if shard_size < 1:
        raise ValueError("shard_size must be >= 1")
    if not tokens:
        return []
    count = math.ceil(len(tokens) / shard_size)
    shards: list[list[str]] = [[] for _ in range(count)]
    for index, token in enumerate(tokens):
        shards[index % count].append(token)
    return shards


def assign_shards_by_market(
    tokens: Sequence[str], token_market: dict[str, str], shard_size: int
) -> list[list[str]]:
    """Like assign_shards, but every token of a market goes on the same connection.

    A price_change carries the changes for all of a market's tokens and is sent to
    every connection subscribed to any of them. Split across connections, each
    update arrives more than once; grouped, it arrives once.
    """
    if shard_size < 1:
        raise ValueError("shard_size must be >= 1")
    markets: dict[str, list[str]] = {}
    for token in tokens:  # keeps the busiest-first order of markets
        markets.setdefault(token_market.get(token, token), []).append(token)
    groups = list(markets.values())
    if not groups:
        return []
    widest = max(len(group) for group in groups)
    if widest > shard_size:
        raise ValueError(f"a market has {widest} tokens, more than shard_size {shard_size}")
    count = math.ceil(len(tokens) / shard_size)
    while True:
        shards: list[list[str]] = [[] for _ in range(count)]
        for index, group in enumerate(groups):
            shards[index % count].extend(group)
        if all(len(shard) <= shard_size for shard in shards):
            return shards
        count += 1


# --------------------------------------------------------------------------------------
# Per-connection state and the aggregate statistics
# --------------------------------------------------------------------------------------


@dataclass
class ConnState:
    conn_id: int
    kind: str  # "main" or "probe"
    assets: list[str]
    connects: int = 0
    handshake_failures: Counter[str] = field(default_factory=Counter)
    closes: Counter[str] = field(default_factory=Counter)
    errors: Counter[str] = field(default_factory=Counter)
    handshake_ms: list[float] = field(default_factory=list)
    first_subscribed_at: float | None = None
    subscribed_at: float = 0.0
    first_message_after_subscribe_ms: float | None = None
    last_snapshot_at: float | None = None
    snapshot_assets: set[str] = field(default_factory=set)
    burst_frames: int = 0
    burst_bytes: int = 0
    frames: int = 0
    bytes: int = 0
    max_frame_bytes: int = 0
    pings_sent: int = 0
    pongs: int = 0
    open: bool = False
    extensions: str = ""

    def snapshot_coverage(self) -> float:
        wanted = set(self.assets)
        return len(self.snapshot_assets & wanted) / len(wanted) if wanted else 0.0


def as_int(value: Any) -> int | None:
    """An integer from an int, an integral float, or a decimal or 0x-hex string; else None."""
    if type(value) is int:  # the common case first (bool is a subclass, so not this branch)
        return value
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    if isinstance(value, str):
        text = value.strip()
        try:
            return int(text, 16) if text[:2].lower() == "0x" else int(text)
        except ValueError:
            return None
    return None


_HEX = re.compile(r"[0-9a-fA-F]+")
_UUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
_DECIMAL = re.compile(r"-?\d+\.\d+")


def value_shape(value: Any) -> str:
    """A value's type and form without the value itself, e.g. ``str:digits:13``."""
    if value is None:
        return "none"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, (int, float)):
        return type(value).__name__
    if isinstance(value, str):
        if value.isdigit():
            form = "digits"
        elif value[:2].lower() == "0x" and _HEX.fullmatch(value[2:]):
            form = "0xhex"
        elif _HEX.fullmatch(value):
            form = "hex"
        elif _UUID.fullmatch(value):
            form = "uuid"
        elif _DECIMAL.fullmatch(value):
            form = "decimal"
        else:
            form = "other"
        return f"str:{form}:{len(value)}"
    return type(value).__name__


class SeqTracker:
    """Checks whether ``seq`` grows by exactly one per update for each key, within an ``epoch``.

    The market channel's docs don't mention ``seq`` or ``epoch``, but the first run saw
    them on books and on every price change. If they're contiguous per token, a gap at
    the source becomes detectable; this measures whether they are.
    """

    # Values profiled per field (types and forms only), enough to see what they look like.
    SHAPE_SAMPLE = 200_000

    def __init__(self) -> None:
        self.last: dict[str, tuple[str, int]] = {}
        self.counts: Counter[str] = Counter()
        self.missing = 0
        self.shapes: dict[str, Counter[str]] = {"epoch": Counter(), "seq": Counter()}
        self.profiled = 0

    def _parse(self, epoch: Any, seq: Any) -> tuple[str, int] | None:
        """``epoch`` as a label (it's only compared for equality) and ``seq`` as an int."""
        if self.profiled < self.SHAPE_SAMPLE:
            self.profiled += 1
            self.shapes["epoch"][value_shape(epoch)] += 1
            self.shapes["seq"][value_shape(seq)] += 1
        q = as_int(seq)
        if q is None:
            self.counts["unparsable_seq"] += 1
            return None
        return ("" if epoch is None else str(epoch)), q

    def snapshot(self, key: str, epoch: Any, seq: Any) -> None:
        parsed = self._parse(epoch, seq)
        if parsed is None:
            return
        e, q = parsed
        previous = self.last.get(key)
        if previous is None:
            self.counts["snapshot_first"] += 1
        elif previous[0] != e:
            self.counts["snapshot_new_epoch"] += 1
        elif q == previous[1]:
            self.counts["snapshot_same_seq"] += 1
        elif q > previous[1]:
            self.counts["snapshot_ahead"] += 1
        else:
            self.counts["snapshot_behind"] += 1
        self.last[key] = (e, q)

    def update(self, key: str, epoch: Any, seq: Any) -> None:
        parsed = self._parse(epoch, seq)
        if parsed is None:
            return
        e, q = parsed
        previous = self.last.get(key)
        if previous is None:
            self.counts["first_seen"] += 1
        elif previous[0] != e:
            self.counts["new_epoch"] += 1
        elif q == previous[1] + 1:
            self.counts["in_order"] += 1
        elif q == previous[1]:
            self.counts["repeat"] += 1
        elif q > previous[1]:
            self.counts["gap"] += 1
            self.missing += q - previous[1] - 1
        else:
            self.counts["backwards"] += 1
        if previous is None or previous[0] != e or q > previous[1]:
            self.last[key] = (e, q)

    def summary(self) -> dict[str, Any]:
        checked = sum(self.counts[k] for k in ("in_order", "repeat", "gap", "backwards"))
        return {
            "keys": len(self.last),
            "counts": dict(self.counts),
            "missing_seq_numbers": self.missing,
            "in_order_share": round(self.counts["in_order"] / checked, 6) if checked else None,
            "value_shapes": {name: dict(shapes.most_common(10)) for name, shapes in self.shapes.items()},
        }


class Stats:
    """Aggregates over every frame from the main (non-probe) connections."""

    def __init__(self, *, seed: int = 7, compression_every: int = 50, compression_cap: int = 32 << 20):
        self.rng = random.Random(seed)  # noqa: S311 (sampling, not crypto)
        self.by_second: dict[int, list[int]] = defaultdict(lambda: [0, 0, 0])  # frames, events, bytes
        self.frames = 0
        self.events = 0
        self.bytes = 0
        self.pongs = 0
        self.non_json = 0
        self.non_json_examples: list[str] = []
        self.list_frames = 0
        self.events_by_type: Counter[str] = Counter()
        self.bytes_by_type: Counter[str] = Counter()
        self.frame_sizes = Reservoir(200_000, self.rng)
        self.max_frame_bytes = 0
        self.events_per_list_frame = Reservoir(50_000, self.rng)
        self.latency_ms: dict[str, Reservoir] = defaultdict(lambda: Reservoir(100_000, self.rng))
        self.window_latency_ms: dict[int, Reservoir] = defaultdict(lambda: Reservoir(20_000, self.rng))
        self.window_start = 0.0
        self.window_s = 300
        self.asset_events: Counter[str] = Counter()
        self.changes_per_price_change = Reservoir(100_000, self.rng)
        self.book_levels = Reservoir(100_000, self.rng)
        self.snapshot_books = 0
        self.keys_by_type: dict[str, Counter[str]] = defaultdict(Counter)
        self.nested_keys: dict[str, Counter[str]] = defaultdict(Counter)
        self.key_samples: Counter[str] = Counter()
        self.missing_timestamp = 0
        self.compression_every = compression_every
        self.compression_cap = compression_cap
        self.compression_sample: list[bytes] = []
        self.compression_sample_bytes = 0
        self.markets_created = 0
        self.markets_resolved = 0
        self.new_market_ids: set[str] = set()
        self.resolved_market_ids: set[str] = set()
        self.seq_by_asset = SeqTracker()
        self.seq_by_market = SeqTracker()
        # The same per-token check on each connection's own stream: with a market split
        # across connections, the cross-connection view counts the copies as repeats.
        self.seq_by_conn_asset = SeqTracker()

    # -- recording -----------------------------------------------------------------

    def record(self, conn: ConnState, message: str | bytes, now: float) -> None:
        if isinstance(message, bytes):
            size = len(message)
            text = message.decode("utf-8", "replace")
        else:
            text = message
            size = text_size(text)
        conn.frames += 1
        conn.bytes += size
        conn.max_frame_bytes = max(conn.max_frame_bytes, size)
        since_subscribe = now - conn.subscribed_at
        in_burst = since_subscribe < SNAPSHOT_WINDOW_S
        if conn.first_message_after_subscribe_ms is None and conn.frames == 1:
            conn.first_message_after_subscribe_ms = round(since_subscribe * 1000, 1)
        if in_burst:
            conn.burst_frames += 1
            conn.burst_bytes += size
        if text == "PONG":
            conn.pongs += 1
            if conn.kind == "main":
                self.pongs += 1
            return
        try:
            payload = orjson.loads(text)
        except orjson.JSONDecodeError:
            if conn.kind == "main":
                self.non_json += 1
                if len(self.non_json_examples) < 5:
                    self.non_json_examples.append(text[:200])
            return
        events = payload if isinstance(payload, list) else [payload]

        if conn.kind == "probe":
            for event in events:
                if in_burst and isinstance(event, dict) and event.get("event_type") == "book":
                    conn.snapshot_assets.add(str(event.get("asset_id")))
                    conn.last_snapshot_at = now
            return

        bucket = self.by_second[int(now)]
        bucket[0] += 1
        bucket[1] += len(events)
        bucket[2] += size
        self.frames += 1
        self.events += len(events)
        self.bytes += size
        self.frame_sizes.add(size)
        self.max_frame_bytes = max(self.max_frame_bytes, size)
        if isinstance(payload, list):
            self.list_frames += 1
            self.events_per_list_frame.add(len(events))
        if self.frames % self.compression_every == 0 and self.compression_sample_bytes < self.compression_cap:
            raw = text.encode("utf-8")
            self.compression_sample.append(raw)
            self.compression_sample_bytes += len(raw)

        share = size / max(1, len(events))
        for event in events:
            if not isinstance(event, dict):
                self.events_by_type["<not an object>"] += 1
                continue
            event_type = str(event.get("event_type") or "<missing>")
            self.events_by_type[event_type] += 1
            self.bytes_by_type[event_type] += share
            self._sample_keys(event_type, event)
            self._record_event(conn, event_type, event, now, in_burst)

    def _sample_keys(self, event_type: str, event: dict[str, Any]) -> None:
        """Field inventory per event type (for the data contracts): every early event, then 1 in 100."""
        self.key_samples[event_type] += 1
        n = self.key_samples[event_type]
        if n > 2_000 and n % 100:
            return
        self.keys_by_type[event_type].update(event.keys())
        for key in ("price_changes", "bids", "asks"):
            items = event.get(key)
            if isinstance(items, list) and items and isinstance(items[0], dict):
                self.nested_keys[f"{event_type}.{key}[]"].update(items[0].keys())
        nested = event.get("event_message")
        if isinstance(nested, dict):
            self.nested_keys[f"{event_type}.event_message"].update(nested.keys())

    def _record_event(
        self, conn: ConnState, event_type: str, event: dict[str, Any], now: float, in_burst: bool
    ) -> None:
        if event_type == "book":
            levels = len(event.get("bids") or []) + len(event.get("asks") or [])
            self.book_levels.add(levels)
            if "seq" in event:
                asset = str(event.get("asset_id"))
                self.seq_by_asset.snapshot(asset, event.get("epoch"), event.get("seq"))
                self.seq_by_conn_asset.snapshot(
                    f"{conn.conn_id}|{asset}", event.get("epoch"), event.get("seq")
                )
            if in_burst:
                conn.snapshot_assets.add(str(event.get("asset_id")))
                conn.last_snapshot_at = now
                self.snapshot_books += 1
                return  # a snapshot, not market activity: no latency or activity count
        if event_type in ASSET_EVENT_TYPES:
            self.asset_events[str(event.get("asset_id"))] += 1
        elif event_type == "price_change":
            changes = event.get("price_changes") or []
            self.changes_per_price_change.add(len(changes))
            for change in changes:
                if isinstance(change, dict):
                    asset = str(change.get("asset_id"))
                    self.asset_events[asset] += 1
                    if "seq" in change:
                        self.seq_by_asset.update(asset, change.get("epoch"), change.get("seq"))
                        self.seq_by_conn_asset.update(
                            f"{conn.conn_id}|{asset}", change.get("epoch"), change.get("seq")
                        )
            if changes and isinstance(changes[0], dict) and "seq" in changes[0]:
                # Same check per market: does seq count events for the whole market instead?
                self.seq_by_market.update(
                    str(event.get("market")), changes[0].get("epoch"), changes[0].get("seq")
                )
        elif event_type == "new_market":
            self.markets_created += 1
            self.new_market_ids.add(str(event.get("id") or event.get("market")))
        elif event_type == "market_resolved":
            self.markets_resolved += 1
            self.resolved_market_ids.add(str(event.get("id") or event.get("market")))

        if event_type in LATENCY_TYPES or event_type == "book":
            stamp = event.get("timestamp")
            try:
                latency = now * 1000 - int(stamp)
            except (TypeError, ValueError):
                self.missing_timestamp += 1
                return
            self.latency_ms[event_type].add(latency)
            if event_type == "price_change" and self.window_start and now >= self.window_start:
                window = int((now - self.window_start) // self.window_s)
                self.window_latency_ms[window].add(latency)

    # -- summary -------------------------------------------------------------------

    def rates(self, start: float, end: float) -> dict[str, Any]:
        """Per-second rates over [start, end), counting seconds with no traffic as zero."""
        first, last = math.ceil(start), int(end)
        seconds = range(first, last)
        if not seconds:
            return {}
        frames = [self.by_second[s][0] if s in self.by_second else 0 for s in seconds]
        events = [self.by_second[s][1] if s in self.by_second else 0 for s in seconds]
        sizes = [self.by_second[s][2] if s in self.by_second else 0 for s in seconds]
        return {
            "window_seconds": len(seconds),
            "frames_per_s": percentiles(frames, (50, 95, 99)),
            "events_per_s": percentiles(events, (50, 95, 99)),
            "bytes_per_s": percentiles(sizes, (50, 95, 99)),
            "frames": sum(frames),
            "events": sum(events),
            "bytes": sum(sizes),
        }

    def compression_ratio(self) -> dict[str, Any]:
        """zlib (gzip's algorithm, level 6) on a 1-in-N sample of frames, written as JSON lines."""
        if not self.compression_sample:
            return {}
        raw = b"\n".join(self.compression_sample)
        packed = zlib.compress(raw, 6)
        return {
            "sample_frames": len(self.compression_sample),
            "sample_bytes": len(raw),
            "zlib6_bytes": len(packed),
            "zlib6_ratio": round(len(packed) / len(raw), 4),
        }

    def activity(self, universe: Universe, top_n: int = 10) -> dict[str, Any]:
        counts = self.asset_events
        total = sum(counts.values())
        if not total:
            return {"assets_with_activity": 0}
        ranked = counts.most_common()
        one_pct = max(1, len(universe.tokens) // 100)
        by_category: Counter[str] = Counter()
        for asset, n in counts.items():
            by_category[universe.token_category.get(asset, "unknown")] += n
        top_assets = []
        for asset, n in ranked[:top_n]:
            market_id = universe.token_market.get(asset, "")
            top_assets.append(
                {
                    "market_slug": universe.market_slug.get(market_id, "?"),
                    "share": round(n / total, 4),
                }
            )
        tiers = [(1e6, ">= $1M"), (1e5, "$100k-1M"), (1e4, "$10k-100k"), (0.0, "$1k-10k")]
        tier_updates: Counter[str] = Counter()
        tier_tokens: Counter[str] = Counter()
        for token in universe.tokens:
            volume = universe.token_volume.get(token, 0.0)
            label = next(name for floor, name in tiers if volume >= floor)
            tier_tokens[label] += 1
            tier_updates[label] += counts.get(token, 0)
        by_volume_tier = [
            {
                "tier": name,
                "tokens": tier_tokens[name],
                "share_of_tokens": round(tier_tokens[name] / max(1, len(universe.tokens)), 4),
                "share_of_updates": round(tier_updates[name] / total, 4),
            }
            for _floor, name in tiers
        ]
        return {
            "asset_updates": total,
            "by_market_volume_tier": by_volume_tier,
            "assets_subscribed": len(universe.tokens),
            "assets_with_activity": len(counts),
            "share_from_top_1pct_assets": round(sum(n for _, n in ranked[:one_pct]) / total, 4),
            "share_from_top_100_assets": round(sum(n for _, n in ranked[:100]) / total, 4),
            "top_assets": top_assets,
            "by_category_top15": [
                {"category": c, "share": round(n / total, 4)} for c, n in by_category.most_common(15)
            ],
        }


# --------------------------------------------------------------------------------------
# WebSocket connections
# --------------------------------------------------------------------------------------


async def heartbeat(ws: Any, conn: ConnState, interval_s: float) -> None:
    while True:
        await asyncio.sleep(interval_s)
        try:
            await ws.send("PING")
        except ConnectionClosed:
            return  # the receive loop records the close
        conn.pings_sent += 1


async def run_connection(
    conn: ConnState,
    stats: Stats,
    stop: asyncio.Event,
    *,
    url: str = WS_URL,
    custom_features: bool = True,
    heartbeat_s: float = HEARTBEAT_S,
    max_size: int = 64 << 20,
    proxy: str | None = None,
    reconnect: bool = True,
    registry: dict[int, Any] | None = None,
    compression: str | None = None,
) -> None:
    """Subscribe to conn.assets and record every frame until stop is set.

    Reconnects with exponential backoff (1 s up to 30 s) if the server closes the
    connection or the network fails, and subscribes again (which re-sends books).
    """
    backoff = 1.0
    subscription = json.dumps(
        {"assets_ids": conn.assets, "type": "market", "custom_feature_enabled": custom_features}
    )
    while not stop.is_set():
        started = time.monotonic()
        try:
            async with connect(
                url,
                user_agent_header=USER_AGENT,
                compression=compression,  # None: plain JSON; "deflate": permessage-deflate
                ping_interval=None,  # the docs ask for text "PING" frames instead
                ping_timeout=None,
                open_timeout=20,
                close_timeout=5,
                max_size=max_size,
                max_queue=1024,
                proxy=proxy,
            ) as ws:
                conn.handshake_ms.append(round((time.monotonic() - started) * 1000, 1))
                if ws.response is not None:
                    conn.extensions = ws.response.headers.get("Sec-WebSocket-Extensions", "")
                conn.connects += 1
                conn.open = True
                if registry is not None:
                    registry[conn.conn_id] = ws
                await ws.send(subscription)
                conn.subscribed_at = time.time()
                if conn.first_subscribed_at is None:
                    conn.first_subscribed_at = conn.subscribed_at
                beat = asyncio.create_task(heartbeat(ws, conn, heartbeat_s))
                try:
                    async for message in ws:
                        stats.record(conn, message, time.time())
                finally:
                    beat.cancel()
                if not stop.is_set():  # the server ended it; our own closes at the end don't count
                    conn.closes[f"{ws.close_code}:{(ws.close_reason or '')[:60]}"] += 1
                backoff = 1.0 if time.monotonic() - started > 60 else backoff
        except InvalidStatus as exc:
            conn.handshake_failures[f"HTTP {exc.response.status_code}"] += 1
        except InvalidHandshake as exc:
            conn.handshake_failures[type(exc).__name__] += 1
        except ConnectionClosed as exc:
            code = exc.rcvd.code if exc.rcvd else None
            reason = exc.rcvd.reason if exc.rcvd else ""
            conn.closes[f"{code}:{reason[:60]}"] += 1
        except (OSError, TimeoutError) as exc:
            conn.errors[type(exc).__name__] += 1
        finally:
            conn.open = False
            if registry is not None:
                registry.pop(conn.conn_id, None)
        if stop.is_set() or not reconnect:
            return
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=backoff)
        backoff = min(30.0, backoff * 2)


async def close_all(registry: dict[int, Any]) -> None:
    await asyncio.gather(*(ws.close() for ws in list(registry.values())), return_exceptions=True)


# --------------------------------------------------------------------------------------
# The run
# --------------------------------------------------------------------------------------


async def run_probes(
    universe: Universe, sizes: Sequence[int], seconds: float, stats: Stats, url: str, proxy: str | None
) -> list[dict[str, Any]]:
    """One connection per size, one after another: how many assets get a book snapshot?"""
    results = []
    for index, size in enumerate(sizes):
        assets = universe.tokens[:size]
        conn = ConnState(conn_id=100_000 + index, kind="probe", assets=assets)
        stop = asyncio.Event()
        registry: dict[int, Any] = {}
        task = asyncio.create_task(
            run_connection(conn, stats, stop, url=url, proxy=proxy, reconnect=False, registry=registry)
        )
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(asyncio.shield(task), timeout=seconds)
        stop.set()
        await close_all(registry)
        await asyncio.gather(task, return_exceptions=True)
        results.append(
            {
                "assets_requested": len(assets),
                "assets_with_book_snapshot": len(conn.snapshot_assets & set(assets)),
                "snapshot_coverage": round(conn.snapshot_coverage(), 4),
                "seconds_to_last_snapshot": round(conn.last_snapshot_at - conn.subscribed_at, 2)
                if conn.last_snapshot_at and conn.subscribed_at
                else None,
                "frames": conn.frames,
                "bytes": conn.bytes,
                "max_frame_bytes": conn.max_frame_bytes,
                "closed_by_server": dict(conn.closes),
                "handshake_failures": dict(conn.handshake_failures),
                "errors": dict(conn.errors),
            }
        )
        log.info("probe %s: %s", size, results[-1])
    return results


def connection_summary(conns: Sequence[ConnState]) -> dict[str, Any]:
    closes: Counter[str] = Counter()
    failures: Counter[str] = Counter()
    errors: Counter[str] = Counter()
    for conn in conns:
        closes.update(conn.closes)
        failures.update(conn.handshake_failures)
        errors.update(conn.errors)
    reconnects = sum(max(0, conn.connects - 1) for conn in conns)
    snapshot_s = [
        conn.last_snapshot_at - conn.first_subscribed_at
        for conn in conns
        if conn.last_snapshot_at and conn.first_subscribed_at
    ]
    return {
        "connections": len(conns),
        "assets_per_connection": percentiles([len(c.assets) for c in conns], (50,)),
        "never_connected": sum(1 for c in conns if c.connects == 0),
        "reconnects": reconnects,
        "server_closes": dict(closes.most_common(10)),
        "handshake_failures": dict(failures),
        "errors": dict(errors),
        "handshake_ms": percentiles([ms for c in conns for ms in c.handshake_ms], (50, 95)),
        "first_message_after_subscribe_ms": percentiles(
            [
                c.first_message_after_subscribe_ms
                for c in conns
                if c.first_message_after_subscribe_ms is not None
            ],
            (50, 95),
        ),
        "snapshot_coverage": percentiles([c.snapshot_coverage() for c in conns], (5, 50)),
        "seconds_to_last_snapshot": percentiles(snapshot_s, (50, 95)),
        "burst_first_minute": {
            "frames": sum(c.burst_frames for c in conns),
            "bytes": sum(c.burst_bytes for c in conns),
            "max_frame_bytes": max((c.max_frame_bytes for c in conns), default=0),
        },
        "negotiated_extensions": dict(Counter(c.extensions or "(none)" for c in conns)),
        "pings_sent": sum(c.pings_sent for c in conns),
        "pongs": sum(c.pongs for c in conns),
    }


def build_summary(
    *,
    args: argparse.Namespace,
    universe: Universe,
    conns: Sequence[ConnState],
    stats: Stats,
    probes: list[dict[str, Any]],
    started_at: float,
    all_open_at: float,
    ended_at: float,
    clock_offsets: dict[str, float | None],
    cpu_s: float,
    capture_cpu_s: float | None = None,
    rx: tuple[int | None, int | None] = (None, None),
) -> dict[str, Any]:
    steady_start = all_open_at + args.warmup_s
    rates = stats.rates(steady_start, ended_at)
    ratio = stats.compression_ratio()
    projections: dict[str, Any] = {}
    if rates:
        mean_bytes = rates["bytes_per_s"]["mean"]
        mean_events = rates["events_per_s"]["mean"]
        projections = {
            "events_per_day_at_mean": round(mean_events * 86_400),
            "raw_json_gb_per_day_at_mean": round(mean_bytes * 86_400 / 1e9, 3),
            "raw_json_gb_per_day_at_p99_second": round(rates["bytes_per_s"]["p99"] * 86_400 / 1e9, 3),
        }
        if ratio:
            projections["zlib6_gb_per_day_at_mean"] = round(
                mean_bytes * 86_400 * ratio["zlib6_ratio"] / 1e9, 3
            )
    total = sum(stats.events_by_type.values()) or 1
    latency = {
        event_type: percentiles(reservoir.values, (50, 95, 99))
        for event_type, reservoir in sorted(stats.latency_ms.items())
    }
    windows = {
        f"{w * stats.window_s // 60}-{(w + 1) * stats.window_s // 60} min": percentiles(r.values, (50, 99))
        for w, r in sorted(stats.window_latency_ms.items())
    }
    usage = resource.getrusage(resource.RUSAGE_SELF)
    wall = max(1e-9, ended_at - started_at)
    capture_wall = max(1e-9, ended_at - all_open_at)
    network: dict[str, Any] = {}
    if rx[0] is not None and rx[1] is not None:
        wire = rx[1] - rx[0]
        payload = sum(v[2] for k, v in stats.by_second.items() if all_open_at <= k < ended_at)
        network = {
            "rx_bytes_while_capturing": wire,
            "rx_bytes_per_s": round(wire / capture_wall),
            "payload_bytes_same_window": payload,
            "wire_to_payload_ratio": round(wire / payload, 4) if payload else None,
            "note": "Interface bytes include TLS and TCP overhead and anything else the host received.",
        }
    minute_series: dict[int, int] = defaultdict(int)
    for second, bucket in stats.by_second.items():
        if all_open_at <= second < ended_at:
            minute_series[int((second - all_open_at) // 60)] += bucket[1]
    return {
        "meta": {
            "tool": "pmrt.measure",
            "started_utc": datetime.fromtimestamp(started_at, UTC).isoformat(timespec="seconds"),
            "ended_utc": datetime.fromtimestamp(ended_at, UTC).isoformat(timespec="seconds"),
            "capture_minutes_after_all_open": round((ended_at - all_open_at) / 60, 2),
            "warmup_seconds_excluded": args.warmup_s,
            "python": sys.version.split()[0],
            "websockets": websockets.__version__,
            "args": {k: v for k, v in vars(args).items() if k not in {"out"}},
            "clock_offset_ms_server_minus_local": clock_offsets,
            "note": "Aggregates only; no raw messages were stored. Latency = local receive time "
            "minus the event's own timestamp (includes clock offset; see clock_offset).",
        },
        "universe": {
            "volume_min_usd": args.volume_min,
            "markets_listed": universe.markets_listed,
            "markets_used": universe.markets_used,
            "markets_without_order_book_or_tokens": universe.markets_without_book,
            "tokens": len(universe.tokens),
            "gamma_pages": universe.pages,
            "gamma_seconds": universe.seconds,
        },
        "connections": connection_summary(conns),
        "probes": probes,
        "steady_state": rates,
        "events_by_type": {
            t: {"events": n, "share": round(n / total, 4), "approx_bytes": round(stats.bytes_by_type[t])}
            for t, n in stats.events_by_type.most_common()
        },
        "frames": {
            "total": stats.frames,
            "list_frames": stats.list_frames,
            "events_per_list_frame": percentiles(stats.events_per_list_frame.values, (50, 95, 99)),
            "bytes": percentiles(stats.frame_sizes.values, (50, 95, 99)),
            "max_bytes": stats.max_frame_bytes,
            "pongs": stats.pongs,
            "non_json": stats.non_json,
            "non_json_examples": stats.non_json_examples,
        },
        "snapshots": {
            "book_snapshots_in_first_minute": stats.snapshot_books,
            "book_levels": percentiles(stats.book_levels.values, (50, 95, 99)),
        },
        "price_change": {
            "changes_per_event": percentiles(stats.changes_per_price_change.values, (50, 95, 99))
        },
        "latency_ms": latency,
        "price_change_latency_ms_by_window": windows,
        "events_without_timestamp": stats.missing_timestamp,
        "unknown_event_types": {t: n for t, n in stats.events_by_type.items() if t not in KNOWN_TYPES},
        "market_lifecycle": {
            "new_market_events": stats.markets_created,
            "new_market_unique": len(stats.new_market_ids),
            "market_resolved_events": stats.markets_resolved,
            "market_resolved_unique": len(stats.resolved_market_ids),
        },
        "sequence_numbers": {
            "per_token": stats.seq_by_asset.summary(),
            "per_market": stats.seq_by_market.summary(),
            "per_connection_and_token": stats.seq_by_conn_asset.summary(),
        },
        "events_per_minute": [minute_series[m] for m in range(max(minute_series, default=-1) + 1)],
        "network": network,
        "activity": stats.activity(universe),
        "compression": ratio,
        "projections": projections,
        "fields_by_type": {t: sorted(keys) for t, keys in sorted(stats.keys_by_type.items())},
        "nested_fields": {k: sorted(v) for k, v in sorted(stats.nested_keys.items())},
        "resources": {
            "cpu_seconds": round(cpu_s, 1),
            "cpu_share_of_one_core": round(cpu_s / wall, 3),
            "cpu_share_of_one_core_while_capturing": round(capture_cpu_s / capture_wall, 3)
            if capture_cpu_s is not None
            else None,
            "max_rss_mb": round(usage.ru_maxrss / 1024, 1),
        },
    }


def log_progress(conns: Sequence[ConnState], stats: Stats, last: list[int], started: float) -> None:
    frames, events, size = stats.frames, stats.events, stats.bytes
    log.info(
        "t+%4.0fs open=%d/%d frames=%d events=%d MB=%.1f | last min: %d events (%.0f/s) | reconnects=%d",
        time.time() - started,
        sum(1 for c in conns if c.open),
        len(conns),
        frames,
        events,
        size / 1e6,
        events - last[0],
        (events - last[0]) / 60,
        sum(max(0, c.connects - 1) for c in conns),
    )
    last[0] = events


async def amain(args: argparse.Namespace) -> dict[str, Any]:
    started_at = time.time()
    cpu_started = time.process_time()
    clock_before = sntp_offset_ms()
    log.info("clock offset before: %s ms", clock_before)

    universe = await asyncio.to_thread(fetch_universe, args.volume_min, max_markets=args.max_markets)
    log.info(
        "universe: %d markets listed, %d used, %d tokens (%d pages, %.1fs)",
        universe.markets_listed,
        universe.markets_used,
        len(universe.tokens),
        universe.pages,
        universe.seconds,
    )
    if args.shard_by == "market":
        shards = assign_shards_by_market(universe.tokens, universe.token_market, args.shard_size)
    else:
        shards = assign_shards(universe.tokens, args.shard_size)
    conns = [ConnState(conn_id=i, kind="main", assets=shard) for i, shard in enumerate(shards)]
    stats = Stats()
    stop = asyncio.Event()
    registry: dict[int, Any] = {}
    tasks = []
    for conn in conns:
        tasks.append(
            asyncio.create_task(
                run_connection(
                    conn,
                    stats,
                    stop,
                    url=args.ws_url,
                    proxy=args.proxy,
                    registry=registry,
                    compression=None if args.compression == "none" else args.compression,
                )
            )
        )
        await asyncio.sleep(args.open_interval_s)
    all_open_at = time.time()
    rx_start = rx_bytes()
    cpu_at_open = time.process_time()
    stats.window_start = all_open_at + args.warmup_s
    log.info("opened %d connections; capturing %.1f min", len(conns), args.minutes)

    probe_task = None
    if args.probe_sizes:
        probe_task = asyncio.create_task(
            run_probes(universe, args.probe_sizes, args.probe_seconds, stats, args.ws_url, args.proxy)
        )

    deadline = all_open_at + args.minutes * 60
    last = [0]
    while (remaining := deadline - time.time()) > 0:
        await asyncio.sleep(min(60.0, remaining))
        log_progress(conns, stats, last, all_open_at)
    ended_at = time.time()
    rx_end = rx_bytes()
    capture_cpu_s = time.process_time() - cpu_at_open
    stop.set()
    await close_all(registry)
    await asyncio.gather(*tasks, return_exceptions=True)
    probes = await probe_task if probe_task else []

    clock_after = sntp_offset_ms()
    return build_summary(
        args=args,
        universe=universe,
        conns=conns,
        stats=stats,
        probes=probes,
        started_at=started_at,
        all_open_at=all_open_at,
        ended_at=ended_at,
        clock_offsets={"before": clock_before, "after": clock_after},
        cpu_s=time.process_time() - cpu_started,
        capture_cpu_s=capture_cpu_s,
        rx=(rx_start, rx_end),
    )


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--minutes", type=float, default=30.0, help="capture time after all connections open")
    parser.add_argument("--shard-size", type=int, default=500, help="asset ids per connection")
    parser.add_argument(
        "--shard-by",
        choices=("token", "market"),
        default="token",
        help="deal tokens out one by one, or keep each market's tokens on one connection",
    )
    parser.add_argument("--volume-min", type=float, default=1000.0, help="lifetime volume cutoff (USD)")
    parser.add_argument("--max-markets", type=int, default=None, help="cap for test runs")
    parser.add_argument(
        "--probe-sizes",
        type=lambda s: [int(x) for x in s.split(",") if x.strip()],
        default=[2000, 5000],
        help="comma-separated asset counts for single-connection probes ('' to skip)",
    )
    parser.add_argument("--probe-seconds", type=float, default=90.0)
    parser.add_argument("--warmup-s", type=float, default=120.0, help="seconds excluded after open")
    parser.add_argument("--open-interval-s", type=float, default=0.5, help="pause between connections")
    parser.add_argument("--ws-url", default=WS_URL)
    parser.add_argument("--proxy", default=None, help="HTTP proxy for the WebSocket (default: none)")
    parser.add_argument(
        "--compression",
        choices=["none", "deflate"],
        default="none",
        help="offer permessage-deflate to the server (to measure bytes on the wire)",
    )
    parser.add_argument("--out", type=Path, default=Path("out/summary.json"))
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args(argv)
    summary = asyncio.run(amain(args))
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary, separators=(",", ":")))
    log.info("summary written to %s", args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

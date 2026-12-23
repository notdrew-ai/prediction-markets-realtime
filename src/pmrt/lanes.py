"""Lanes: the platform split by market, so each stage can use more than one core.

Capture and the normalizer each run in one Python process, so each uses at most one core.
On a host with slow cores that's the limit (ADR 0016: about 7,400 frames a second used a
whole core each). A lane is a whole pipeline for a slice of the markets: its own capture,
its own raw topic and its own normalizer, all writing the same derived topics, which the
one sink stores.

A market's lane comes from a stable hash of its id, so a market never changes lane while
the number of lanes stays the same. Inside a lane everything ADR 0007 relies on still
holds: one partition, read in the order that lane's capture received every frame, and a
token never moves to another lane on a restart.

With one lane, the default, every name stays as it was: the raw topic ``pm.raw.v1``, the
consumer group ``pmrt-normalizer`` and the connections ``c000``, ``c001``, ...
"""

from __future__ import annotations

import dataclasses
import zlib
from typing import TYPE_CHECKING

from pmrt.capture.frames import RAW_TOPIC

if TYPE_CHECKING:  # the normalizer imports this module and needn't load the measuring tool
    from pmrt import measure

NORMALIZER_GROUP = "pmrt-normalizer"


def check(lanes: int, lane: int) -> None:
    if lanes < 1:
        raise ValueError(f"lanes must be at least 1, not {lanes}")
    if not 0 <= lane < lanes:
        raise ValueError(f"lane must be from 0 to {lanes - 1}, not {lane}")


def lane_of(market: str, lanes: int) -> int:
    """The lane a market belongs to. CRC-32, not ``hash()``, which Python salts per process."""
    return zlib.crc32(market.encode()) % lanes


def raw_topic(lanes: int, lane: int) -> str:
    check(lanes, lane)
    return RAW_TOPIC if lanes == 1 else f"{RAW_TOPIC}.lane{lane}"


def normalizer_group(lanes: int, lane: int) -> str:
    check(lanes, lane)
    return NORMALIZER_GROUP if lanes == 1 else f"{NORMALIZER_GROUP}-lane{lane}"


def connection_prefix(lanes: int, lane: int) -> str:
    """Connection names are part of some row ids (a session gap's), so two lanes must not
    both have a ``c000``."""
    check(lanes, lane)
    return "c" if lanes == 1 else f"l{lane}c"


def keep(universe: measure.Universe, lanes: int, lane: int) -> measure.Universe:
    """The part of a listing in this lane: its markets and their tokens, busiest first as
    listed. With one lane, the listing itself."""
    check(lanes, lane)
    if lanes == 1:
        return universe
    tokens = [t for t in universe.tokens if lane_of(universe.token_market.get(t, t), lanes) == lane]
    kept = set(tokens)
    markets = {universe.token_market.get(t, t) for t in tokens}
    return dataclasses.replace(
        universe,
        tokens=tokens,
        token_category={t: c for t, c in universe.token_category.items() if t in kept},
        token_market={t: m for t, m in universe.token_market.items() if t in kept},
        market_slug={m: s for m, s in universe.market_slug.items() if m in markets},
        token_volume={t: v for t, v in universe.token_volume.items() if t in kept},
        market_info={m: i for m, i in universe.market_info.items() if m in markets},
        last_price={m: p for m, p in universe.last_price.items() if m in markets},
        markets_used=len(markets),
    )

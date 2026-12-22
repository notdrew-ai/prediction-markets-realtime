"""The last market list, kept on disk so a restarted capture reconnects at once.

Listing ~16,000 markets from the Gamma API takes about a minute, and capture did that
before reconnecting, so every restart left a gap of about two minutes on every
connection (the chaos test measured it). Capture now saves each listing, and on start
reconnects from the saved one if it's recent and for the same volume cutoff, then lists
again straight away and applies the difference on the open sockets.

The file also keeps which tokens each connection held (the plan). Markets are dealt to
connections round-robin in volume order, and live refreshes add markets wherever
there's room, so dealing the list again after a restart moved almost every token to
another connection (the chaos test saw the normalizer drop and rebuild ~16,000 books).
Resuming the saved plan keeps every token where it was.

With lanes (``pmrt.lanes``) each capture keeps its own file, and a file records the lane
it's for: a listing saved with another number of lanes holds other markets, so it isn't
used. Files written before lanes count as lane 0 of 1.
"""

from __future__ import annotations

import logging
import os
import time
from collections.abc import Callable
from pathlib import Path
from typing import NamedTuple

import orjson

from pmrt import measure

log = logging.getLogger(__name__)

FILE_VERSION = 1  # "plan" is optional, so files written before it still load

Plan = list[list[str]]  # each connection's tokens, in connection order


class Saved(NamedTuple):
    universe: measure.Universe
    saved_unix: float
    plan: Plan | None  # None when the file has none, or it doesn't match the listing


def save(
    path: Path,
    universe: measure.Universe,
    volume_min: float,
    plan: Plan | None = None,
    *,
    lanes: int = 1,
    lane: int = 0,
) -> int:
    """Write the listing, and the plan if given, atomically (temp file, sync, rename);
    returns the file's size."""
    path.parent.mkdir(parents=True, exist_ok=True)
    data = {
        "version": FILE_VERSION,
        "saved_unix": time.time(),
        "volume_min": volume_min,
        "lanes": lanes,
        "lane": lane,
        "tokens": universe.tokens,
        "token_market": universe.token_market,
    }
    if plan is not None:
        data["plan"] = plan
    body = orjson.dumps(data)
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("wb") as out:
        out.write(body)
        out.flush()
        os.fsync(out.fileno())
    os.replace(tmp, path)
    return len(body)


def load(
    path: Path,
    volume_min: float,
    max_age_s: float,
    now: Callable[[], float] = time.time,
    *,
    lanes: int = 1,
    lane: int = 0,
) -> Saved | None:
    """The saved listing, when it was saved and its plan, or None if there's none, it's
    older than ``max_age_s``, it's for another volume cutoff or lane, or it can't be read."""
    try:
        data = orjson.loads(path.read_bytes())
        if data.get("version") != FILE_VERSION or data.get("volume_min") != volume_min:
            return None
        if (data.get("lanes", 1), data.get("lane", 0)) != (lanes, lane):
            log.info("the saved universe %s is for another lane; listing first", path)
            return None
        saved = float(data["saved_unix"])
        if not 0 <= now() - saved <= max_age_s:
            return None
        tokens = [str(t) for t in data["tokens"]]
        token_market = {str(t): str(m) for t, m in data["token_market"].items()}
        plan = data.get("plan")
        if plan is not None:
            plan = [[str(t) for t in shard] for shard in plan]
    except FileNotFoundError:
        return None
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        log.warning("ignoring the saved universe %s: %r", path, exc)
        return None
    if not tokens:
        return None
    if plan is not None and sorted(t for shard in plan for t in shard) != sorted(tokens):
        log.warning("ignoring the saved plan in %s: it doesn't hold each listed token once", path)
        plan = None
    universe = measure.Universe(tokens=tokens, token_category={}, token_market=token_market, market_slug={})
    return Saved(universe, saved, plan)

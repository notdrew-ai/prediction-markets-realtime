"""The last market list, kept on disk so a restarted capture reconnects at once.

Listing ~16,000 markets from the Gamma API takes about a minute, and capture did that
before reconnecting, so every restart left a gap of about two minutes on every
connection (the chaos test measured it). Capture now saves each listing, and on start
reconnects from the saved one if it's recent and for the same volume cutoff, then lists
again straight away and applies the difference on the open sockets.
"""

from __future__ import annotations

import logging
import os
import time
from collections.abc import Callable
from pathlib import Path

import orjson

from pmrt import measure

log = logging.getLogger(__name__)

FILE_VERSION = 1


def save(path: Path, universe: measure.Universe, volume_min: float) -> int:
    """Write the listing atomically (temp file, sync, rename); returns its size."""
    path.parent.mkdir(parents=True, exist_ok=True)
    body = orjson.dumps(
        {
            "version": FILE_VERSION,
            "saved_unix": time.time(),
            "volume_min": volume_min,
            "tokens": universe.tokens,
            "token_market": universe.token_market,
        }
    )
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("wb") as out:
        out.write(body)
        out.flush()
        os.fsync(out.fileno())
    os.replace(tmp, path)
    return len(body)


def load(
    path: Path, volume_min: float, max_age_s: float, now: Callable[[], float] = time.time
) -> tuple[measure.Universe, float] | None:
    """The saved listing and when it was saved, or None if there's none, it's older than
    ``max_age_s``, it's for another volume cutoff, or it can't be read."""
    try:
        data = orjson.loads(path.read_bytes())
        if data.get("version") != FILE_VERSION or data.get("volume_min") != volume_min:
            return None
        saved = float(data["saved_unix"])
        if not 0 <= now() - saved <= max_age_s:
            return None
        tokens = [str(t) for t in data["tokens"]]
        token_market = {str(t): str(m) for t, m in data["token_market"].items()}
    except FileNotFoundError:
        return None
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        log.warning("ignoring the saved universe %s: %r", path, exc)
        return None
    if not tokens:
        return None
    universe = measure.Universe(tokens=tokens, token_category={}, token_market=token_market, market_slug={})
    return universe, saved

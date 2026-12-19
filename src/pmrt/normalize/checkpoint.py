"""The normalizer's checkpoint: its state at a raw-topic offset, saved to one file.

Without it, a restarted normalizer replays the whole raw buffer (6 hours) to rebuild
its books, which at ~28 µs a record is hours of catch-up. With it, a restart loads the
latest checkpoint and replays only what came after.

The file is gzip'd JSON, written to a temporary file, synced and renamed into place, so
a crash while saving leaves the previous checkpoint whole. The offset is the next raw
record to process; everything derived from the records before it was delivered before
the save, and everything after it is derived again (row identities absorb repeats).
"""

from __future__ import annotations

import gzip
import logging
import os
import time
from pathlib import Path
from typing import Any

import orjson

log = logging.getLogger(__name__)
FILE_VERSION = 1


def save(path: Path, topic: str, offset: int, state: dict[str, Any]) -> int:
    """Write the checkpoint atomically; returns its size in bytes."""
    path.parent.mkdir(parents=True, exist_ok=True)
    body = orjson.dumps(
        {
            "file_version": FILE_VERSION,
            "topic": topic,
            "offset": offset,
            "saved_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "state": state,
        }
    )
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("wb") as raw:
        with gzip.GzipFile(fileobj=raw, mode="wb", compresslevel=1) as out:
            out.write(body)
        raw.flush()
        os.fsync(raw.fileno())
    os.replace(tmp, path)
    return path.stat().st_size


def load(path: Path, topic: str) -> dict[str, Any] | None:
    """The saved checkpoint for ``topic``, or None (none saved, another topic, unreadable)."""
    if not path.exists():
        return None
    try:
        with gzip.open(path, "rb") as f:
            saved = orjson.loads(f.read())
    except (OSError, EOFError, orjson.JSONDecodeError) as exc:
        log.warning("checkpoint %s unreadable, not used: %r", path, exc)
        return None
    if saved.get("file_version") != FILE_VERSION or saved.get("topic") != topic:
        log.warning(
            "checkpoint %s is for %s (file version %s), not used",
            path,
            saved.get("topic"),
            saved.get("file_version"),
        )
        return None
    return saved

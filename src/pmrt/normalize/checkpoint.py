"""The normalizer's checkpoint: its state at a raw-topic offset, saved to one file.

Without it, a restarted normalizer replays the whole raw buffer (6 hours) to rebuild
its books, which at ~28 µs a record is hours of catch-up. With it, a restart loads the
latest checkpoint and replays only what came after.

The file is gzip'd JSON, written to a temporary file, synced and renamed into place, so
a crash while saving leaves the previous checkpoint whole. The offset is the next raw
record to process; everything derived from the records before it was delivered before
the save, and everything after it is derived again (row identities absorb repeats).

The daily check of the store (``pmrt.verify_live``) starts from an older one, so every half hour's
first is held on to for as long as the raw topic goes back (``keep``).

Saving is two steps: ``encode`` turns the state into bytes and must run before the
processor changes again (the state shares its live books, so nothing is copied); ``write``
compresses and stores those bytes and can run on another thread, since zlib and file
writes let the processing go on (the service does that: see ``Normalizer.checkpoint``).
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
OLDER = "older"  # the folder next to the checkpoint, with one file per half hour, named by its time
KEEP_EVERY_S, KEEP_AFTER_S = 1800, 600  # the first after 10 and after 40 past each hour ...
KEEP_FOR_S = 6 * 3600  # ... for as long as the raw topic goes back


def encode(topic: str, offset: int, state: dict[str, Any]) -> bytes:
    """The checkpoint as JSON bytes. Books' price levels are dicts keyed by price, written
    as JSON objects (keys become strings; ``Processor.restore`` turns them back)."""
    return orjson.dumps(
        {
            "file_version": FILE_VERSION,
            "topic": topic,
            "offset": offset,
            "saved_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "state": state,
        },
        option=orjson.OPT_NON_STR_KEYS,
    )


def save(path: Path, topic: str, offset: int, state: dict[str, Any]) -> int:
    """Encode and write in one go; returns the file's size in bytes."""
    return write(path, encode(topic, offset, state))


def write(path: Path, body: bytes) -> int:
    """Compress ``body`` into ``path`` atomically; returns the file's size in bytes."""
    path.parent.mkdir(parents=True, exist_ok=True)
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


def keep(path: Path, now: float) -> bool:
    """Hold on to the checkpoint just written, if it's the first of its half hour, and drop the
    ones from before the raw topic begins. It costs nothing: the next save puts a new file in
    this one's place, and until then both names are the same file. Returns whether it was."""
    folder = path.with_name(OLDER)
    folder.mkdir(exist_ok=True)
    there = sorted(int(file.name.split(".")[0]) for file in folder.glob("[0-9]*.json.gz"))
    for saved in there:
        if now - saved > KEEP_FOR_S:
            (folder / f"{saved}.json.gz").unlink()
    if there and (there[-1] - KEEP_AFTER_S) // KEEP_EVERY_S == (int(now) - KEEP_AFTER_S) // KEEP_EVERY_S:
        return False
    os.link(path, folder / f"{int(now)}.json.gz")
    return True


def newest_before(path: Path, at: float) -> Path | None:
    """The newest of the kept checkpoints that was saved by then."""
    saved = [int(file.name.split(".")[0]) for file in path.with_name(OLDER).glob("[0-9]*.json.gz")]
    fit = [when for when in saved if when <= at]
    return path.with_name(OLDER) / f"{max(fit)}.json.gz" if fit else None

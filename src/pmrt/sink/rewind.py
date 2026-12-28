"""Where the sink starts reading: where it stopped, or 15 minutes before that if the server has
restarted since (ADR 0036).

ClickHouse answers an insert before the rows are on the disk, and the sink then commits its offsets,
which the broker does put on the disk. If the power goes, those rows are gone, and by the offsets they
were stored. So the first time the sink starts after the server did, it moves its offsets 15 minutes
back. A file says for which boot of the server that has been done. The tables keep one of each row, so
what was there already changes nothing.
"""

from __future__ import annotations

import logging
import os
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)

REWIND_MS = 15 * 60_000  # the kernel writes a file to the disk within half a minute or so
READ_S = 30.0
BOOT_ID = Path("/proc/sys/kernel/random/boot_id")  # a new one every time the kernel starts; containers see it


def boot_id(path: Path = BOOT_ID) -> str:
    return path.read_text().strip()


def starts(consumer: Any, reader: Any, partitions: list[Any], done: Path, boot: str) -> list[Any]:
    """The partitions, each with the offset to start from. ``done`` is the file that says for which
    boot the offsets have been moved back, and ``reader`` a second consumer, to look up when the last
    committed messages were written."""
    committed = consumer.committed(partitions, timeout=READ_S)
    if done.exists() and done.read_text() == boot:
        return committed
    before = [at for at in committed if at.offset > 0]
    if before:
        _move_back(consumer, reader, before)
    # Only now: if this process dies before it, the next one does the same again. And not on every
    # start, or a sink that keeps dying would move back further than it gets each time
    done.parent.mkdir(parents=True, exist_ok=True)
    new = done.with_name(done.name + ".new")
    new.write_text(boot)
    os.replace(new, done)
    return committed


def _move_back(consumer: Any, reader: Any, committed: list[Any]) -> None:
    """Change these offsets to the ones of 15 minutes before the newest message among them, and
    commit that."""
    from confluent_kafka import TopicPartition

    stopped_ms = newest(reader, [TopicPartition(at.topic, at.partition, at.offset - 1) for at in committed])
    if stopped_ms is None:
        return  # the topics are empty: the server was off for longer than they keep a message
    since_ms = stopped_ms - REWIND_MS
    since = [TopicPartition(at.topic, at.partition, since_ms) for at in committed]
    earlier = {
        (at.topic, at.partition): at.offset
        for at in consumer.offsets_for_times(since, timeout=READ_S)
        if at.offset >= 0  # there's nothing that late in the others
    }
    again = 0
    for at in committed:
        offset = min(at.offset, earlier.get((at.topic, at.partition), at.offset))
        again += at.offset - offset
        at.offset = offset
    consumer.commit(offsets=committed, asynchronous=False)
    log.info(
        "the server has restarted since the sink stopped: reading %d messages again, from %s UTC on",
        again,
        datetime.fromtimestamp(since_ms / 1000, UTC).strftime("%Y-%m-%d %H:%M:%S"),
    )


def newest(reader: Any, messages: list[Any], timeout_s: float = READ_S) -> int | None:
    """When the newest of these messages was written, in milliseconds. None if their partitions are
    empty by now."""
    from confluent_kafka import TopicPartition

    there = []
    for at in messages:
        first, end = reader.get_watermark_offsets(TopicPartition(at.topic, at.partition), timeout=timeout_s)
        if end > first:
            there.append(TopicPartition(at.topic, at.partition, max(at.offset, first)))
    reader.assign(there)
    waiting = {(at.topic, at.partition) for at in there}
    found: int | None = None
    deadline = time.monotonic() + timeout_s
    while waiting:
        if time.monotonic() > deadline:  # don't go on without knowing: start again
            raise TimeoutError(f"couldn't read the last committed messages of {sorted(waiting)}")
        for msg in reader.consume(num_messages=len(waiting), timeout=1.0):
            if msg.error() or (msg.topic(), msg.partition()) not in waiting:
                continue
            waiting.discard((msg.topic(), msg.partition()))
            reader.pause([TopicPartition(msg.topic(), msg.partition())])  # one is enough, on to the others
            _, written_ms = msg.timestamp()
            found = max(found or 0, written_ms)
    reader.unassign()
    return found

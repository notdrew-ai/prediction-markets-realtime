"""Releases raw records from many partitions in the order capture received them.

Each partition holds a few connections' records, already in receive order. A token
stays on one connection while capture runs, but when capture restarts, it lists the
markets again and most tokens land on another connection, often on another partition.
A reader that takes partitions in whatever chunks the consumer hands it (a replay, or
the normalizer catching up after a restart) could then apply a token's newer updates
before its older ones: the chaos test saw 444 invented `seq` gaps and different rows.

So every reader releases records oldest first across partitions (by capture's receive
time, then partition, then offset). It releases a record only when every partition that
could still hold an older one has a record buffered or is known to be at its end: a
partition at its end holds nothing back. Live, partitions reach their end within a fetch,
so this adds little delay; in a replay, the order is the same every time.
"""

from __future__ import annotations

import heapq
from collections import deque
from collections.abc import Iterable, Iterator
from typing import Any


def recv_ns(msg: Any) -> int:
    for key, value in msg.headers() or []:
        if key == "recv_ns" and value:
            try:
                return int(value)
            except ValueError:
                return 0
    return 0


class TimeOrderedMerge:
    """``high``/``low``: a partition whose buffer passes ``high`` records should be paused
    (it is ahead in time of the others) and resumed once below ``low``, so memory stays
    bounded while a slower partition catches up."""

    def __init__(self, *, high: int = 50_000, low: int = 10_000) -> None:
        self.buffers: dict[int, deque[tuple[int, int, Any]]] = {}
        self.assigned: set[int] = set()
        self.at_end: set[int] = set()  # partitions with nothing more to read for now
        self.high, self.low = high, low
        self.paused: set[int] = set()

    def assign(self, partitions: Iterable[int]) -> None:
        self.assigned = set(partitions)
        self.at_end &= self.assigned

    def add(self, msg: Any) -> None:
        p = msg.partition()
        self.buffers.setdefault(p, deque()).append((recv_ns(msg), msg.offset(), msg))
        self.at_end.discard(p)

    def end(self, partition: int) -> None:
        """The partition is read to its end (for now)."""
        self.at_end.add(partition)

    def waiting_on(self) -> set[int]:
        """Partitions that may still deliver an older record than anything buffered."""
        return {p for p in self.assigned if p not in self.at_end and not self.buffers.get(p)}

    def buffered(self) -> int:
        return sum(len(b) for b in self.buffers.values())

    def to_pause(self) -> set[int]:
        """Partitions to pause now (marked paused)."""
        over = {p for p, b in self.buffers.items() if len(b) > self.high and p not in self.paused}
        self.paused |= over
        return over

    def to_resume(self) -> set[int]:
        """Paused partitions to resume now (marked running)."""
        under = {p for p in self.paused if len(self.buffers.get(p, ())) < self.low}
        self.paused -= under
        return under

    def ready(self) -> Iterator[Any]:
        """Release records oldest first for as long as the order is certain: until a
        partition that may still deliver an older record has nothing buffered."""
        if self.waiting_on():
            return
        heads = [(buf[0][0], p, buf[0][1]) for p, buf in self.buffers.items() if buf]
        heapq.heapify(heads)
        while heads:
            _, p, _ = heapq.heappop(heads)
            buf = self.buffers[p]
            yield buf.popleft()[2]
            if buf:
                heapq.heappush(heads, (buf[0][0], p, buf[0][1]))
            elif p in self.assigned and p not in self.at_end:
                return  # its next record could be older than every head left

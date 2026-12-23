"""What capture writes to the raw topic: every WebSocket frame as received, numbered.

Capture never parses a frame. It stamps the receive time and numbers it within its
WebSocket session, so a missing number on the broker side means a loss inside the
platform, not at the source. Capture's own events (connected, subscribed, closed)
are numbered in the same sequence as ``control`` records, so the raw topic also says
when each connection was down.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import orjson

RAW_TOPIC = "pm.raw.v1"
DATA = "data"
CONTROL = "control"


@dataclass(slots=True, eq=False)  # one per frame: a frozen one takes three times as long to make
class Record:
    conn: str  # stable connection name, e.g. "c007"; the message key, so one partition
    session: str  # new for every WebSocket session (every connect)
    seq: int  # 1, 2, 3, ... within the session, over data and control records
    recv_ns: int  # wall-clock receive time, nanoseconds since the Unix epoch
    kind: str  # DATA: a frame from Polymarket; CONTROL: capture's own event
    payload: bytes  # DATA: the frame's bytes, unparsed; CONTROL: a small JSON object

    def headers(self) -> list[tuple[str, bytes]]:
        return [
            ("session", self.session.encode()),
            ("seq", str(self.seq).encode()),
            ("recv_ns", str(self.recv_ns).encode()),
            ("kind", self.kind.encode()),
        ]


class Session:
    """Numbers the records of one WebSocket session."""

    def __init__(self, conn: str, *, clock_ns: Callable[[], int] = time.time_ns) -> None:
        self.conn = conn
        self.id = uuid.uuid4().hex
        self.clock_ns = clock_ns
        self.last_seq = 0
        self.data_records = 0

    def data(self, payload: bytes, recv_ns: int | None = None) -> Record:
        self.data_records += 1
        return self._next(DATA, payload, recv_ns)

    def control(self, event: str, **fields: Any) -> Record:
        return self._next(CONTROL, orjson.dumps({"event": event, **fields}), None)

    def _next(self, kind: str, payload: bytes, recv_ns: int | None) -> Record:
        self.last_seq += 1
        stamp = recv_ns if recv_ns is not None else self.clock_ns()
        return Record(self.conn, self.id, self.last_seq, stamp, kind, payload)


def parse_headers(headers: list[tuple[str, bytes]] | None) -> dict[str, str]:
    """Kafka headers back into a dict of strings (the verifier and the normalizer use this)."""
    return {key: value.decode() for key, value in headers or [] if value is not None}

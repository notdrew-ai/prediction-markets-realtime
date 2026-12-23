"""What capture writes to the raw topic: every WebSocket frame as received, numbered.

Capture never parses a frame. It stamps the receive time and numbers it within its
WebSocket session, so a missing number on the broker side means a loss inside the
platform, not at the source. Capture's own events (connected, subscribed, closed)
are numbered in the same sequence as ``control`` records, so the raw topic also says
when each connection was down.

Records travel together (ADR 0025): one message to the broker holds a round of them, some
50 ms of what came in, in the order it was read. ``pack`` writes it and ``read`` takes it
apart, for the normalizer and for every check.
"""

from __future__ import annotations

import struct
import time
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

import orjson

RAW_TOPIC = "pm.raw.v1"
DATA = "data"
CONTROL = "control"
ROUND = "records"  # the header of a message that holds a round: how many records are in it
HEAD = struct.Struct("<IH")  # its records, and the length of the list of sessions that follows
# A record: its session's place in that list, control or not, number, receive time, length
ENTRY = struct.Struct("<HBQQI")


@dataclass(slots=True, eq=False)  # one per frame: a frozen one takes three times as long to make
class Record:
    conn: str  # stable connection name, e.g. "c007"
    session: str  # new for every WebSocket session (every connect)
    seq: int  # 1, 2, 3, ... within the session, over data and control records
    recv_ns: int  # wall-clock receive time, nanoseconds since the Unix epoch
    kind: str  # DATA: a frame from Polymarket; CONTROL: capture's own event
    payload: bytes  # DATA: the frame's bytes, unparsed; CONTROL: a small JSON object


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


Received = tuple[str, str, bytes, int, str, int]  # connection, kind, payload, recv_ns, session, number


def pack(records: Sequence[Record]) -> bytes:
    """A round as one message: the sessions its records belong to, an entry of 23 bytes for
    each record, then their payloads, byte for byte as received."""
    places: dict[str, int] = {}
    sessions: list[str] = []
    entries: list[bytes] = []
    for r in records:
        place = places.get(r.session)
        if place is None:
            place = places[r.session] = len(places)
            sessions.append(f"{r.conn} {r.session}")
        entries.append(ENTRY.pack(place, r.kind != DATA, r.seq, r.recv_ns, len(r.payload)))
    listed = "\n".join(sessions).encode()
    return b"".join([HEAD.pack(len(records), len(listed)), listed, *entries, *(r.payload for r in records)])


def unpack(value: bytes) -> list[Received]:
    """What ``pack`` was given. Raises ValueError if this isn't all of it."""
    try:
        count, length = HEAD.unpack_from(value)
        entries = HEAD.size + length
        at = entries + count * ENTRY.size
        sessions = [line.split(" ") for line in value[HEAD.size : entries].decode().split("\n")]
        records: list[Received] = []
        for place, control, seq, recv_ns, size in ENTRY.iter_unpack(value[entries:at]):
            conn, session = sessions[place]
            records.append((conn, CONTROL if control else DATA, value[at : at + size], recv_ns, session, seq))
            at += size
    except (struct.error, IndexError, UnicodeDecodeError) as exc:
        raise ValueError(f"not a round of records: {exc}") from exc
    if at != len(value) or len(records) != count:
        raise ValueError(f"a round of {count} records that should be {at} bytes is {len(value)}")
    return records


def read(message: Any) -> list[Received]:
    """The records in one message of the raw topic, in order. Raises ValueError if there are none."""
    headers = dict(message.headers() or ())
    if ROUND in headers:
        return unpack(message.value() or b"")
    # A record by itself, with its number in headers, as every one was before ADR 0025
    try:
        session, seq = headers["session"].decode(), int(headers["seq"])
        kind, recv_ns = headers["kind"].decode(), int(headers["recv_ns"])
    except (KeyError, AttributeError) as exc:
        raise ValueError(f"no usable header {exc}") from exc
    return [((message.key() or b"").decode(), kind, message.value() or b"", recv_ns, session, seq)]

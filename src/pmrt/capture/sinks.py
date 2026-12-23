"""Where capture's records go: Redpanda in production, a list in tests.

``KafkaSink`` uses confluent-kafka (librdkafka). ``acks=all`` with idempotence means a
retried send can't duplicate or reorder records within a partition, and records are
batched and compressed with zstd. ``send`` never blocks the WebSocket reader: when
librdkafka's queue is full, records wait in an in-memory overflow, oldest first. Past
``max_overflow_bytes`` a record is dropped and counted. Its number is already taken,
so the drop shows up as a gap in the raw topic instead of disappearing.
"""

from __future__ import annotations

import functools
import logging
from collections import deque
from collections.abc import Callable
from typing import Any, Protocol

from pmrt.capture.frames import DATA, Record

log = logging.getLogger(__name__)


class Sink(Protocol):
    def send(self, record: Record) -> None: ...

    def poll(self) -> None: ...

    def flush(self, timeout_s: float) -> int: ...

    def stats(self) -> dict[str, int]: ...


class MemorySink:
    """Keeps every record in a list (tests and dry runs)."""

    def __init__(self) -> None:
        self.records: list[Record] = []

    def send(self, record: Record) -> None:
        self.records.append(record)

    def poll(self) -> None:
        return None

    def flush(self, timeout_s: float) -> int:
        return 0

    def stats(self) -> dict[str, int]:
        return {"sent": len(self.records), "delivered": len(self.records)}


class Producer(Protocol):  # the part of confluent_kafka.Producer this uses
    def produce(self, topic: str, **kwargs: Any) -> None: ...

    def poll(self, timeout: float = ...) -> int: ...

    def flush(self, timeout: float = ...) -> int: ...


class KafkaSink:
    def __init__(
        self,
        producer: Producer,
        topic: str,
        *,
        max_overflow_bytes: int = 512 << 20,
        on_delivery: Callable[[Record], None] | None = None,
        on_delivery_every: int = 1,
    ) -> None:
        """``on_delivery`` hears about the delivery of every ``on_delivery_every``-th record
        (capture uses 16 for its delivery-time histogram: a busy capture sends ~18k records
        a second, and a histogram update for each cost real CPU)."""
        self.producer = producer
        self.topic = topic
        self.max_overflow_bytes = max_overflow_bytes
        self.on_delivery = on_delivery
        self.on_delivery_every = max(1, on_delivery_every)
        self._key_bytes: dict[str, bytes] = {}  # conn -> encoded once
        self._session_bytes: dict[str, bytes] = {}
        self.overflow: deque[Record] = deque()
        self.overflow_bytes = 0
        self.max_overflow_seen = 0
        self.sent = 0
        self.produced = 0
        self.delivered = 0
        self.failed = 0
        self.dropped = 0
        self.dropped_bytes = 0

    @classmethod
    def connect(
        cls,
        brokers: str,
        topic: str,
        *,
        username: str | None = None,
        password: str | None = None,
        mechanism: str = "SCRAM-SHA-256",
        **kwargs: Any,
    ) -> KafkaSink:
        from confluent_kafka import Producer as KafkaProducer

        config: dict[str, Any] = {
            "bootstrap.servers": brokers,
            "client.id": "pmrt-capture",
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "zstd",
            "linger.ms": 50,
            "batch.size": 1 << 20,
            "message.max.bytes": 4 << 20,  # a resubscribe snapshot frame reached 905 KB
            "queue.buffering.max.kbytes": 256 << 10,  # 256 MB inside librdkafka
            "queue.buffering.max.messages": 1_000_000,
        }
        if username:
            config |= {
                "security.protocol": "SASL_PLAINTEXT",
                "sasl.mechanism": mechanism,
                "sasl.username": username,
                "sasl.password": password or "",
            }
        return cls(KafkaProducer(config), topic, **kwargs)

    def send(self, record: Record) -> None:
        self.sent += 1
        if self.overflow or not self._produce(record):
            self._queue(record)
            self._drain()

    def poll(self) -> None:
        self.producer.poll(0)
        self._drain()

    def flush(self, timeout_s: float) -> int:
        """Deliver everything possible within the timeout; returns what's still pending."""
        self._drain()
        while self.overflow:
            self.producer.flush(min(timeout_s, 1.0))
            before = len(self.overflow)
            self._drain()
            if len(self.overflow) == before:
                break
        pending = self.producer.flush(timeout_s)
        return pending + len(self.overflow)

    def stats(self) -> dict[str, int]:
        return {
            "sent": self.sent,
            "delivered": self.delivered,
            "failed": self.failed,
            "dropped": self.dropped,
            "dropped_bytes": self.dropped_bytes,
            "overflow_records": len(self.overflow),
            "overflow_bytes": self.overflow_bytes,
            "max_overflow_bytes_seen": self.max_overflow_seen,
        }

    def _produce(self, record: Record) -> bool:
        # The same headers as Record.headers(), with the per-connection and per-session
        # parts encoded once instead of for every record.
        key = self._key_bytes.get(record.conn)
        if key is None:
            key = self._key_bytes[record.conn] = record.conn.encode()
        session = self._session_bytes.get(record.session)
        if session is None:
            if len(self._session_bytes) > 10_000:
                self._session_bytes.clear()
            session = self._session_bytes[record.session] = record.session.encode()
        report: Callable[[Any, Any], None] = self._delivered
        if self.on_delivery and self.produced % self.on_delivery_every == 0:
            report = functools.partial(self._delivered, record=record)
        try:
            self.producer.produce(
                self.topic,
                key=key,
                value=record.payload,
                headers=[
                    ("session", session),
                    ("seq", b"%d" % record.seq),
                    ("recv_ns", b"%d" % record.recv_ns),
                    ("kind", b"data" if record.kind is DATA else record.kind.encode()),
                ],
                on_delivery=report,
            )
        except BufferError:
            return False
        self.produced += 1
        return True

    def _queue(self, record: Record) -> None:
        size = len(record.payload)
        if self.overflow_bytes + size > self.max_overflow_bytes:
            self.dropped += 1
            self.dropped_bytes += size
            log.error("overflow full: dropped %s seq %s (%d bytes)", record.conn, record.seq, size)
            return
        self.overflow.append(record)
        self.overflow_bytes += size
        self.max_overflow_seen = max(self.max_overflow_seen, self.overflow_bytes)

    def _drain(self) -> None:
        while self.overflow:
            record = self.overflow[0]
            if not self._produce(record):
                return
            self.overflow.popleft()
            self.overflow_bytes -= len(record.payload)

    def _delivered(self, err: Any, msg: Any, record: Record | None = None) -> None:
        if err is not None:
            self.failed += 1
            seq = dict(msg.headers() or ()).get("seq", b"?").decode()
            log.error("delivery failed for %s seq %s: %s", (msg.key() or b"?").decode(), seq, err)
            return
        self.delivered += 1
        if record is not None and self.on_delivery:
            self.on_delivery(record)

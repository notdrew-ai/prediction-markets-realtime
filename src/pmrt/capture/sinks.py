"""Where capture's records go: Redpanda in production, a list in tests.

``KafkaSink`` uses confluent-kafka (librdkafka). What came in between two calls of
``end_round`` leaves as one message (ADR 0025): handing over each frame by itself took up
to a third of capture's CPU. ``acks=all`` with idempotence means a retried send can't
duplicate or reorder messages within a partition, and they're batched and compressed
with zstd. ``send`` never blocks the WebSocket reader: when librdkafka's queue is full,
rounds wait in an in-memory overflow, oldest first. Past ``max_overflow_bytes`` a round is
dropped and its records counted. Their numbers are already taken, so the drop shows up as
a gap in the raw topic instead of disappearing.
"""

from __future__ import annotations

import functools
import logging
from collections import deque
from collections.abc import Callable
from typing import Any, NamedTuple, Protocol

from pmrt.capture.frames import ROUND, Record, pack

log = logging.getLogger(__name__)
ROUND_BYTES = 1 << 20  # a round this big leaves at once: snapshots are up to 905 KB each


class Sink(Protocol):
    def send(self, record: Record) -> None: ...

    def end_round(self) -> None:
        """Everything read together has been sent."""

    def poll(self) -> None: ...

    def flush(self, timeout_s: float) -> int: ...

    def stats(self) -> dict[str, int]: ...


class MemorySink:
    """Keeps every record in a list (tests and dry runs)."""

    def __init__(self) -> None:
        self.records: list[Record] = []

    def send(self, record: Record) -> None:
        self.records.append(record)

    def end_round(self) -> None:
        return None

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


class Packed(NamedTuple):
    value: bytes
    first: Record
    records: int


class KafkaSink:
    def __init__(
        self,
        producer: Producer,
        topic: str,
        *,
        max_overflow_bytes: int = 512 << 20,
        on_delivery: Callable[[Record], None] | None = None,
    ) -> None:
        """``on_delivery`` hears about every round the broker has, with its first record."""
        self.producer = producer
        self.topic = topic
        self.max_overflow_bytes = max_overflow_bytes
        self.on_delivery = on_delivery
        self.round: list[Record] = []  # what came in since the last end_round()
        self.round_bytes = 0
        self.overflow: deque[Packed] = deque()
        self.overflow_records = 0
        self.overflow_bytes = 0
        self.max_overflow_seen = 0
        self.sent = 0  # these four count records, not rounds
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
        self.round.append(record)
        self.round_bytes += len(record.payload)
        if self.round_bytes >= ROUND_BYTES:
            self.end_round()

    def end_round(self) -> None:
        if not self.round:
            return
        packed = Packed(pack(self.round), self.round[0], len(self.round))
        self.round, self.round_bytes = [], 0
        if self.overflow or not self._produce(packed):
            self._queue(packed)
            self._drain()

    def poll(self) -> None:
        self.end_round()  # what waits for one, if capture reads without rounds (READ_PAUSE_MS=0)
        self.producer.poll(0)
        self._drain()

    def flush(self, timeout_s: float) -> int:
        """Deliver everything possible within the timeout; returns how many rounds are still
        pending."""
        self.end_round()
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
            "overflow_records": self.overflow_records,
            "overflow_bytes": self.overflow_bytes,
            "max_overflow_bytes_seen": self.max_overflow_seen,
        }

    def _produce(self, packed: Packed) -> bool:
        try:
            self.producer.produce(
                self.topic,
                value=packed.value,
                headers=[(ROUND, b"%d" % packed.records)],
                # Not the whole of it: librdkafka has its own copy until it's delivered
                on_delivery=functools.partial(self._delivered, packed.first, packed.records),
            )
        except BufferError:
            return False
        return True

    def _queue(self, packed: Packed) -> None:
        size = len(packed.value)
        if self.overflow_bytes + size > self.max_overflow_bytes:
            self.dropped += packed.records
            self.dropped_bytes += size
            log.error("overflow full: dropped %d records (%d bytes)", packed.records, size)
            return
        self.overflow.append(packed)
        self.overflow_records += packed.records
        self.overflow_bytes += size
        self.max_overflow_seen = max(self.max_overflow_seen, self.overflow_bytes)

    def _drain(self) -> None:
        while self.overflow:
            packed = self.overflow[0]
            if not self._produce(packed):
                return
            self.overflow.popleft()
            self.overflow_records -= packed.records
            self.overflow_bytes -= len(packed.value)

    def _delivered(self, first: Record, records: int, err: Any, _: Any) -> None:
        if err is not None:
            self.failed += records
            log.error(
                "delivery failed for %d records, from %s seq %d on: %s", records, first.conn, first.seq, err
            )
            return
        self.delivered += records
        if self.on_delivery:
            self.on_delivery(first)

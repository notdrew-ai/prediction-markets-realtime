"""Where capture's records go: Redpanda in production, a list in tests.

``KafkaSink`` uses confluent-kafka (librdkafka). What came in over 50 ms leaves as one
message, compressed with zstd (ADR 0025): handing over each frame by itself took up to a
third of capture's CPU. ``acks=all`` with idempotence means a retried send can't duplicate or
reorder messages within a partition. At most five messages are on their way at a time, and
while the broker is slow the next one gets bigger instead (ADR 0027). The first one goes alone:
a broker that's still starting can refuse it and take the second, and then the first is lost
(ADR 0041).

``send`` never blocks the WebSocket reader: messages that can't leave yet wait in memory,
oldest first. Past ``max_overflow_bytes`` a message is dropped and its records counted.
Their numbers are already taken, so the drop shows up as a gap in the raw topic instead of
disappearing.

If the broker has lost a message that it had answered for, librdkafka can't promise the order
any more, and never sends again. ``broken`` says so, and capture starts again (ADR 0036). So it
does when a message may not have been stored: every connection then gets new books, and the
time without them is a recorded gap.
"""

from __future__ import annotations

import functools
import logging
import time
from collections import deque
from collections.abc import Callable
from typing import Any, NamedTuple, Protocol

from confluent_kafka import KafkaError, KafkaException

from pmrt.capture.frames import ROUND, Record, pack
from pmrt.kafka import not_stored

log = logging.getLogger(__name__)
MESSAGE_MS = 50  # how long the first record of a message waits for others
MESSAGE_BYTES = 2 << 20  # at this size it's full: a snapshot is up to 905 KB, and the broker takes 4 MB
# Messages the broker hasn't answered for yet. librdkafka sends at most five of one partition
# at a time. A sixth would wait in its queue, and its thread spins on that, using up to a whole
# core, until an answer comes (ADR 0027).
ON_THE_WAY = 5


class Sink(Protocol):
    broken: str | None  # why the broker doesn't get everything any more

    def send(self, record: Record) -> None: ...

    def end_round(self) -> None:
        """Everything read together has been sent: a good moment for a message to leave."""

    def poll(self) -> None: ...

    def flush(self, timeout_s: float) -> int: ...

    def stats(self) -> dict[str, int]: ...


class MemorySink:
    """Keeps every record in a list (tests and dry runs)."""

    def __init__(self) -> None:
        self.records: list[Record] = []
        self.broken: str | None = None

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
        message_ms: float = MESSAGE_MS,
        max_overflow_bytes: int = 768 << 20,
        on_delivery: Callable[[Record], None] | None = None,
    ) -> None:
        """``on_delivery`` hears about every message the broker has, with its first record."""
        self.producer = producer
        self.topic = topic
        self.message_ms = message_ms
        self.max_overflow_bytes = max_overflow_bytes
        self.on_delivery = on_delivery
        self.next: list[Record] = []  # what the next message holds so far
        self.next_bytes = 0
        self.next_since = 0.0  # when the first of it came in, on the monotonic clock
        self.on_the_way = 0  # messages the broker hasn't answered for
        self.overflow: deque[Packed] = deque()  # messages that wait for their turn
        self.overflow_records = 0
        self.overflow_bytes = 0
        self.max_overflow_seen = 0
        self.sent = 0  # these four count records, not messages
        self.delivered = 0
        self.failed = 0
        self.dropped = 0
        self.dropped_bytes = 0
        self.broken: str | None = None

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
            "linger.ms": 0,  # the records did their waiting here
            "message.max.bytes": 4 << 20,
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
        if not self.next:
            self.next_since = time.monotonic()
        self.next.append(record)
        self.next_bytes += len(record.payload)
        if self.next_bytes >= MESSAGE_BYTES:
            self._pack()
            self._drain()

    def end_round(self) -> None:
        if self.on_the_way:
            self._hear(0)  # each of the broker's answers makes room for a message
        room = self._room() and not self.overflow
        if self.next and room and (time.monotonic() - self.next_since) * 1000 >= self.message_ms:
            self._pack()
        self._drain()

    def poll(self) -> None:
        self.end_round()

    def flush(self, timeout_s: float) -> int:
        """Deliver everything possible within the timeout; returns how many messages are still
        pending."""
        until = time.monotonic() + timeout_s
        if self.next:
            self._pack()
        while True:
            self._drain()
            left = until - time.monotonic()
            if left <= 0 or self.broken or not (self.on_the_way or self.overflow):
                return self.on_the_way + len(self.overflow)
            self._hear(min(left, 0.1))

    def stats(self) -> dict[str, int]:
        return {
            "sent": self.sent,
            "delivered": self.delivered,
            "failed": self.failed,
            "dropped": self.dropped,
            "dropped_bytes": self.dropped_bytes,
            "overflow_records": self.overflow_records,
            "overflow_bytes": self.overflow_bytes,
            "messages_on_the_way": self.on_the_way,
            "max_overflow_bytes_seen": self.max_overflow_seen,
        }

    def _room(self) -> bool:
        """Whether another message may leave. Until the broker has the first one, only that one."""
        return self.on_the_way < (ON_THE_WAY if self.delivered else 1)

    def _produce(self, packed: Packed) -> bool:
        if self.broken:
            return False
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
        except KafkaException as exc:
            self._is_it_broken(exc)
            return False
        self.on_the_way += 1  # before the answer: that only comes from poll()
        return True

    def _hear(self, timeout: float) -> None:
        try:
            self.producer.poll(timeout)
        except KafkaException as exc:  # it raises this once, and then never sends again
            self._is_it_broken(exc)

    def _is_it_broken(self, exc: KafkaException) -> None:
        error = exc.args[0]
        if not (error.fatal() or error.code() == KafkaError._FATAL):
            raise exc
        self.broken = self.broken or error.str()

    def _pack(self) -> None:
        """What came in becomes a message, behind the ones that still wait for their turn."""
        packed = Packed(pack(self.next), self.next[0], len(self.next))
        self.next, self.next_bytes = [], 0
        size = len(packed.value)
        if self.overflow_bytes + size > self.max_overflow_bytes:
            self.dropped += packed.records
            self.dropped_bytes += size
            log.error("overflow full: dropped %d records (%d bytes)", packed.records, size)
            return
        self.overflow.append(packed)
        self.overflow_records += packed.records
        self.overflow_bytes += size

    def _drain(self) -> None:
        """Send what waits, oldest first, while there's room on the way."""
        while self.overflow and self._room() and self._produce(self.overflow[0]):
            packed = self.overflow.popleft()
            self.overflow_records -= packed.records
            self.overflow_bytes -= len(packed.value)
        self.max_overflow_seen = max(self.max_overflow_seen, self.overflow_bytes)

    def _delivered(self, first: Record, records: int, error: Any, message: Any) -> None:
        self.on_the_way -= 1
        if (why := not_stored(error, message)) is not None:
            self.failed += records
            log.error(
                "delivery failed for %d records, from %s seq %d on: %s", records, first.conn, first.seq, why
            )
            self.broken = self.broken or why
            return
        self.delivered += records
        if self.on_delivery:
            self.on_delivery(first)

"""The normalizer: raw topic in, derived topics out, at least once.

It reads ``pm.raw.v1`` from the start of the retained buffer every time it starts, so
every book is rebuilt from its snapshot (books live only in memory; checkpoints come
with the failure tests). Derived rows go to their topics keyed by market. Raw offsets
are committed only after the producer has delivered every row from them, so a crash
re-derives a stretch it had already published; the rows' content ids make the repeat
harmless downstream. Frames that can't be read go to the dead-letter topic.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any

import orjson

from pmrt.capture.frames import RAW_TOPIC, parse_headers
from pmrt.normalize.derived import TOPICS
from pmrt.normalize.processor import Processor
from pmrt.sink.clickhouse import DLQ_TOPIC

log = logging.getLogger(__name__)


class Normalizer:
    def __init__(
        self,
        consumer: Any,
        producer: Any,
        *,
        raw_topic: str = RAW_TOPIC,
        commit_every_s: float = 1.0,
        lateness_ms: int = 5_000,
        on_progress: Callable[[Normalizer], None] | None = None,
    ) -> None:
        self.consumer = consumer
        self.producer = producer
        self.raw_topic = raw_topic
        self.commit_every_s = commit_every_s
        self.on_progress = on_progress
        self.processor = Processor(self._publish, lateness_ms=lateness_ms, on_bad=self._dead_letter)
        self.records = 0
        self.published = 0
        self.dead_letters = 0
        self.json_bytes: dict[str, int] = {}  # published bytes per kind, to size the derived data
        self.last_record_at: float | None = None  # monotonic time of the newest raw record
        self._current: tuple[int, int] = (-1, -1)  # partition, offset of the record being processed

    def run(self, should_stop: Callable[[], bool]) -> None:
        from confluent_kafka import OFFSET_BEGINNING

        def from_the_start(consumer: Any, partitions: list[Any]) -> None:
            for partition in partitions:
                partition.offset = OFFSET_BEGINNING  # rebuild every book from its snapshot
            consumer.assign(partitions)

        self.consumer.subscribe([self.raw_topic], on_assign=from_the_start)
        last_commit = time.monotonic()
        try:
            while not should_stop():
                for msg in self.consumer.consume(num_messages=5_000, timeout=0.5):
                    if msg.error():
                        log.warning("consumer error: %s", msg.error())
                        continue
                    self.handle(msg)
                if time.monotonic() - last_commit >= self.commit_every_s:
                    self.checkpoint()
                    last_commit = time.monotonic()
        finally:
            self.processor.finish()  # rows for the minutes still open
            self.checkpoint()

    def handle(self, msg: Any) -> None:
        headers = parse_headers(msg.headers())
        self._current = (msg.partition(), msg.offset())
        session, seq = headers.get("session"), headers.get("seq")
        self.processor.record(
            (msg.key() or b"").decode(),
            headers.get("kind", ""),
            msg.value() or b"",
            int(headers.get("recv_ns", "0") or 0),
            f"{session}:{seq}" if session and seq else None,
        )
        self.records += 1
        self.last_record_at = time.monotonic()

    def checkpoint(self) -> None:
        """Deliver everything published so far, then commit the raw offsets behind it."""
        from pmrt.sink.clickhouse import commit

        remaining = self.producer.flush(60)
        if remaining:
            raise RuntimeError(f"{remaining} derived rows not delivered; not committing")
        commit(self.consumer)
        if self.on_progress:
            self.on_progress(self)

    def _publish(self, kind: str, row: dict[str, Any]) -> None:
        topic = TOPICS[kind]
        key = (row.get("market") or row.get("conn") or "").encode()
        value = orjson.dumps(row)
        self.json_bytes[kind] = self.json_bytes.get(kind, 0) + len(value)
        while True:
            try:
                self.producer.produce(topic, key=key, value=value)
                break
            except BufferError:  # the producer's queue is full: let it deliver, then retry
                self.producer.poll(0.1)
        self.published += 1

    def _dead_letter(self, conn: str, payload: bytes, reason: str) -> None:
        partition, offset = self._current
        self.producer.produce(
            DLQ_TOPIC,
            value=payload,
            headers=[
                ("source", b"normalizer"),
                ("reason", reason.encode()),
                ("conn", conn.encode()),
                ("raw", f"{self.raw_topic}/{partition}/{offset}".encode()),
            ],
        )
        self.dead_letters += 1

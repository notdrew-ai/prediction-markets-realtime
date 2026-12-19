"""The normalizer: raw topic in, derived topics out, at least once.

It reads ``pm.raw.v1`` from the start of the retained buffer every time it starts, so
every book is rebuilt from its snapshot (books live only in memory). Records are
processed in capture's receive order across partitions (``merge``), so a token that
moved to another connection when capture restarted is still applied in order, and a
catch-up after a restart derives what a live run did. Derived rows go to their topics
keyed by market. A raw offset is committed only after the record was processed and every
row from it delivered, so a crash re-derives a stretch it had already published; the
rows' ids make the repeat harmless downstream. Unreadable frames go to the dead-letter
topic.
"""

from __future__ import annotations

import bisect
import logging
import time
from collections.abc import Callable
from typing import Any

import orjson

from pmrt.capture.frames import RAW_TOPIC
from pmrt.normalize.derived import TOPICS
from pmrt.normalize.merge import TimeOrderedMerge, recv_ns
from pmrt.normalize.processor import Processor
from pmrt.normalize.replay import feed, pace
from pmrt.sink.clickhouse import DLQ_TOPIC

log = logging.getLogger(__name__)


class LagHistogram:
    """Milliseconds in fixed buckets: enough for p50/p90/p99 without keeping every value."""

    BOUNDS = (5, 10, 25, 50, 100, 250, 500, 1_000, 2_000, 5_000, 10_000, 30_000, 60_000)

    def __init__(self) -> None:
        self.counts = [0] * (len(self.BOUNDS) + 1)
        self.total = 0

    def add(self, ms: float) -> None:
        self.counts[bisect.bisect_left(self.BOUNDS, ms)] += 1
        self.total += 1

    def quantile(self, q: float) -> float | None:
        """The bucket bound below which ``q`` of the values fall (an upper estimate)."""
        if not self.total:
            return None
        seen = 0
        for bound, count in zip((*self.BOUNDS, float("inf")), self.counts, strict=True):
            seen += count
            if seen >= q * self.total:
                return bound
        return None

    def summary(self) -> dict[str, float | None]:
        return {f"p{int(q * 1000) / 10:g}": self.quantile(q) for q in (0.5, 0.9, 0.99, 0.999)}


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
        self.merge = TimeOrderedMerge()
        self.lag_ms = LagHistogram()  # capture's receive time to this record being processed
        self.processed: dict[int, int] = {}  # partition -> next offset after the last record processed

    def run(self, should_stop: Callable[[], bool]) -> None:
        """Needs a consumer with ``enable.partition.eof``: a partition at its end must say so,
        or the merge waits for it."""
        from confluent_kafka import OFFSET_BEGINNING, KafkaError

        def from_the_start(consumer: Any, partitions: list[Any]) -> None:
            for partition in partitions:
                partition.offset = OFFSET_BEGINNING  # rebuild every book from its snapshot
            self.merge.assign(partition.partition for partition in partitions)
            consumer.assign(partitions)

        self.consumer.subscribe([self.raw_topic], on_assign=from_the_start)
        last_commit = time.monotonic()
        try:
            while not should_stop():
                for msg in self.consumer.consume(num_messages=5_000, timeout=0.5):
                    error = msg.error()
                    if error is None:
                        self.merge.add(msg)
                    elif error.code() == KafkaError._PARTITION_EOF:
                        self.merge.end(msg.partition())
                    else:
                        log.warning("consumer error: %s", error)
                for msg in self.merge.ready():
                    self.handle(msg)
                pace(self.consumer, self.raw_topic, self.merge)
                if time.monotonic() - last_commit >= self.commit_every_s:
                    self.checkpoint()
                    last_commit = time.monotonic()
        finally:
            self.processor.finish()  # rows for the minutes still open
            self.checkpoint()

    def handle(self, msg: Any) -> None:
        self._current = (msg.partition(), msg.offset())
        received = recv_ns(msg)
        if received:
            self.lag_ms.add((time.time_ns() - received) / 1e6)
        feed(self.processor, msg)
        self.processed[msg.partition()] = msg.offset() + 1
        self.records += 1
        self.last_record_at = time.monotonic()

    def checkpoint(self) -> None:
        """Deliver everything published so far, then commit the raw offsets behind it."""
        from confluent_kafka import TopicPartition

        from pmrt.sink.clickhouse import commit

        remaining = self.producer.flush(60)
        if remaining:
            raise RuntimeError(f"{remaining} derived rows not delivered; not committing")
        # The records processed, not the ones read: some may still wait in the merge.
        commit(self.consumer, [TopicPartition(self.raw_topic, p, o) for p, o in self.processed.items()])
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

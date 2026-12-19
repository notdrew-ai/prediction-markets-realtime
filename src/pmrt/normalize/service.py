"""The normalizer: raw topic in, derived topics out, at least once.

It resumes from its checkpoint (``checkpoint``: its state at a raw offset, saved every
few minutes) when it has a usable one, and otherwise reads ``pm.raw.v1`` from the start
of the retained buffer, so every book is rebuilt from its snapshot. The raw topic has
one partition, so records are processed in the order capture received them, across
connections: a token that moved to another connection when capture restarted is still
applied in order, and a catch-up after a restart derives what a live run did. Derived
rows go to their topics keyed by market. A raw offset is committed only after the
record was processed and every row from it delivered, so a crash re-derives a stretch
it had already published; the rows' ids make the repeat harmless downstream. Unreadable
frames go to the dead-letter topic.
"""

from __future__ import annotations

import bisect
import logging
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import orjson

from pmrt.capture.frames import RAW_TOPIC
from pmrt.normalize import checkpoint
from pmrt.normalize.derived import TOPICS
from pmrt.normalize.processor import Processor
from pmrt.normalize.replay import feed
from pmrt.sink.clickhouse import DLQ_TOPIC

log = logging.getLogger(__name__)


def _recv_ns(msg: Any) -> int:
    for key, value in msg.headers() or []:
        if key == "recv_ns" and value:
            return int(value)
    return 0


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
        checkpoint_path: Path | None = None,
        checkpoint_every_s: float = 300.0,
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
        self.lag_ms = LagHistogram()  # capture's receive time to this record being processed
        self.processed: dict[int, int] = {}  # partition -> next offset after the last record processed
        self.checkpoint_path = checkpoint_path
        self.checkpoint_every_s = checkpoint_every_s
        self.last_saved = time.monotonic()
        self.resumed_from: int | None = None  # the checkpoint offset this run started at, if any
        self.saves: list[dict[str, float]] = []  # each checkpoint save: seconds and bytes

    def run(self, should_stop: Callable[[], bool]) -> None:
        from confluent_kafka import OFFSET_BEGINNING

        def resume(consumer: Any, partitions: list[Any]) -> None:
            if len(partitions) > 1:  # see pmrt.normalize.replay.single_partition
                raise SystemExit(f"{self.raw_topic} has {len(partitions)} partitions; it needs exactly 1")
            for partition in partitions:
                offset = self._resume_offset(consumer, partition.partition)
                partition.offset = OFFSET_BEGINNING if offset is None else offset
            consumer.assign(partitions)

        self.consumer.subscribe([self.raw_topic], on_assign=resume)
        last_commit = time.monotonic()
        try:
            while not should_stop():
                # consume() waits until its batch is full or the timeout passes, so the timeout
                # bounds the wait: at most 100 ms (5,000 records took ~300 ms to arrive at 16k a
                # second with the old 0.5 s timeout), and batches stay large when it's busy.
                for msg in self.consumer.consume(num_messages=5_000, timeout=0.1):
                    if msg.error():
                        log.warning("consumer error: %s", msg.error())
                        continue
                    self.handle(msg)
                if time.monotonic() - last_commit >= self.commit_every_s:
                    self.checkpoint()
                    last_commit = time.monotonic()
        finally:
            self.processor.finish()  # rows for the minutes still open
            self.checkpoint(save=True)

    def _resume_offset(self, consumer: Any, partition: int) -> int | None:
        """The checkpoint's offset, with its state restored, if there is a usable one."""
        if self.checkpoint_path is None:
            return None
        saved = checkpoint.load(self.checkpoint_path, self.raw_topic)
        if saved is None:
            return None
        from confluent_kafka import TopicPartition

        low, high = consumer.get_watermark_offsets(TopicPartition(self.raw_topic, partition), timeout=30)
        offset = saved["offset"]
        if not low <= offset <= high:
            log.warning(
                "checkpoint at offset %d is outside the retained %d-%d; starting from the beginning",
                offset,
                low,
                high,
            )
            return None
        self.processor.restore(saved["state"])
        self.processed[partition] = offset
        self.resumed_from = offset
        log.info("resumed from the checkpoint saved %s at offset %d", saved["saved_utc"], offset)
        return offset

    def handle(self, msg: Any) -> None:
        self._current = (msg.partition(), msg.offset())
        received = _recv_ns(msg)
        if received:
            self.lag_ms.add((time.time_ns() - received) / 1e6)
        feed(self.processor, msg)
        self.processed[msg.partition()] = msg.offset() + 1
        self.records += 1
        self.last_record_at = time.monotonic()

    def checkpoint(self, *, save: bool = False) -> None:
        """Deliver everything published so far, then commit the raw offsets behind it; every
        ``checkpoint_every_s`` (or with ``save``) also write the state at that offset."""
        from confluent_kafka import TopicPartition

        from pmrt.sink.clickhouse import commit

        remaining = self.producer.flush(60)
        if remaining:
            raise RuntimeError(f"{remaining} derived rows not delivered; not committing")
        commit(self.consumer, [TopicPartition(self.raw_topic, p, o) for p, o in self.processed.items()])
        due = time.monotonic() - self.last_saved >= self.checkpoint_every_s
        if self.checkpoint_path is not None and self.processed and (save or due):
            started = time.monotonic()
            [offset] = self.processed.values()  # one partition
            size = checkpoint.save(self.checkpoint_path, self.raw_topic, offset, self.processor.state())
            self.last_saved = time.monotonic()
            self.saves.append({"seconds": round(self.last_saved - started, 2), "bytes": size})
            log.info(
                "checkpoint saved at offset %d: %d bytes in %.2f s", offset, size, self.last_saved - started
            )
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

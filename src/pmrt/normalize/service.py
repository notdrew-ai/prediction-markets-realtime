"""The normalizer: raw topic in, derived topics out, at least once.

It resumes from its checkpoint (``checkpoint``: its state at a raw offset, saved every
few minutes) when it has a usable one, and otherwise reads ``pm.raw.v1`` from the start
of the retained buffer, so every book is rebuilt from its snapshot. The raw topic has
one partition, so records are processed in the order capture received them, across
connections: a token that moved to another connection when capture restarted is still
applied in order, and a catch-up after a restart derives what a live run did. Derived
rows go to their topics keyed by market. A raw offset is committed only after the
record was processed and every row from it delivered, so a crash re-derives a stretch
it had already published; the rows' ids make the repeat harmless downstream. Processing
goes on while the broker takes those rows in (``Stretch``), and the rollups have a producer
of their own, so that trades and prices don't queue behind them (ADR 0026). Unreadable
frames go to the dead-letter topic.
"""

from __future__ import annotations

import logging
import time
from collections import deque
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path
from typing import Any

import orjson

from pmrt.capture.frames import RAW_TOPIC
from pmrt.kafka import not_stored
from pmrt.normalize import checkpoint
from pmrt.normalize.derived import ROLLUPS, TOPICS
from pmrt.normalize.histogram import LagHistogram
from pmrt.normalize.processor import SETTLED_MS, Processor
from pmrt.normalize.replay import feed
from pmrt.sink.clickhouse import DLQ_TOPIC, commit

log = logging.getLogger(__name__)
DELIVERED_WITHIN_S = 60.0  # rows the broker hasn't taken by then: stop, and start again from the commit


class Stretch:
    """The rows published between two commits, and what has to wait until the broker has every
    one of them: committing the raw offsets behind them, and at times writing the checkpoint
    of the state they came with."""

    __slots__ = ("ended", "lost", "offsets", "received", "save", "waiting", "why")

    def __init__(self) -> None:
        self.waiting = 0  # rows the broker hasn't answered for
        self.lost = 0  # rows it refused for good, or may not have
        self.why = ""
        self.received: list[tuple[int, int]] = []  # when capture got what these rows are from, how much
        self.offsets: dict[int, int] = {}  # partition -> the next raw offset, when the stretch ended
        self.save: Callable[[], None] | None = None  # writes the state at those offsets
        self.ended = 0.0  # when, on the monotonic clock; 0 while it's still going

    def answered(self, error: Any, message: Any) -> None:
        """Called from the producer's poll() and flush(). A row that fails for good (its topic
        doesn't exist, say) leaves the producer's queue like a delivered one, so without this
        the offsets behind it would be committed and the row lost."""
        self.waiting -= 1
        if (why := not_stored(error, message)) is not None:
            self.lost += 1
            self.why = why


class Normalizer:
    def __init__(
        self,
        consumer: Any,
        producer: Any,
        *,
        rollups: Any = None,
        raw_topic: str = RAW_TOPIC,
        lane: int = 0,
        commit_every_s: float = 1.0,
        lateness_ms: int = SETTLED_MS,
        on_progress: Callable[[Normalizer], None] | None = None,
        checkpoint_path: Path | None = None,
        checkpoint_every_s: float = 300.0,
    ) -> None:
        """``rollups`` is the producer for the rows of kinds ``ROLLUPS``; without it they go
        through ``producer`` like the rest."""
        self.consumer = consumer
        self.producer = producer
        self.rollups = producer if rollups is None else rollups
        self.raw_topic = raw_topic
        self.commit_every_s = commit_every_s
        self.on_progress = on_progress
        self.processor = Processor(
            self._publish, lane=lane, lateness_ms=lateness_ms, on_bad=self._dead_letter
        )
        self.records = 0
        self.published = 0
        self.stretch = Stretch()  # what's being published now
        self.ended: deque[Stretch] = deque()  # over, but the broker doesn't have all of it yet
        self.dead_letters = 0
        self.json_bytes: dict[str, int] = {}  # published bytes per kind, to size the derived data
        self.last_record_at: float | None = None  # monotonic time of the newest raw record
        self._current: tuple[int, int] = (-1, -1)  # partition, offset of the message being processed
        self.lag_ms = LagHistogram()  # capture's receive time to this record being processed
        self.delivered_ms = LagHistogram()  # and to the broker having its stretch's rows
        self.processed: dict[int, int] = {}  # partition -> next offset after the last message processed
        self.checkpoint_path = checkpoint_path
        self.checkpoint_every_s = checkpoint_every_s
        self.last_saved = time.monotonic()
        self.resumed_from: int | None = None  # the checkpoint offset this run started at, if any
        self.saves: deque[dict[str, float]] = deque(maxlen=20)  # recent saves: seconds and bytes
        self.saves_total = 0
        self.save_errors = 0
        self.last_saved_unix: float | None = None
        self._writer = (
            ThreadPoolExecutor(max_workers=1, thread_name_prefix="checkpoint") if checkpoint_path else None
        )
        self._writing: Future[None] | None = None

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
        while not should_stop():
            # consume() waits until its batch is full or the timeout passes, so the timeout
            # bounds the wait. 20 messages are a second of the stream: catching up, it still
            # stops, commits and saves in time.
            for msg in self.consumer.consume(num_messages=20, timeout=0.1):
                if msg.error():
                    log.warning("consumer error: %s", msg.error())
                    continue
                self.handle(msg)
            if time.monotonic() - last_commit >= self.commit_every_s:
                self._end_stretch()
                last_commit = time.monotonic()
            self._commit_delivered()
        # Only a clean stop gets here. After an error the state may hold half a round, so nothing
        # more is committed or saved: the next start goes on from the last checkpoint.
        self.processor.finish()  # rows for the minutes still open
        self._commit_everything()
        if self._writer is not None:
            self._writer.shutdown(wait=True)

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
        partition, offset = self._current = msg.partition(), msg.offset()
        records, received = feed(self.processor, msg)
        if received:
            self.lag_ms.add((time.time_ns() - received) / 1e6, records)
            self.stretch.received.append((received, records))
        self.processed[partition] = offset + 1
        self.records += records
        self.last_record_at = time.monotonic()

    def _end_stretch(self, *, final: bool = False) -> None:
        """Whatever is published from here on belongs to the next commit. Every
        ``checkpoint_every_s`` (and at the end) the state goes with this one."""
        stretch, self.stretch = self.stretch, Stretch()
        stretch.offsets, stretch.ended = dict(self.processed), time.monotonic()
        due = stretch.ended - self.last_saved >= self.checkpoint_every_s
        if self.checkpoint_path is not None and self.processed and (final or due):
            stretch.save = self._encoded(self.checkpoint_path, final=final)
        self.ended.append(stretch)
        if self.on_progress:
            self.on_progress(self)

    def _commit_delivered(self) -> None:
        """Commit what the broker has all the rows of, oldest first, without waiting for the
        rest: when its disk is slow, only the commits fall behind, not the processing."""
        for producer in (self.producer, self.rollups):
            producer.poll(0)
        self._check()
        done = None
        while self.ended and not self.ended[0].waiting:
            done = self.ended.popleft()
            self._time(done)
            if done.save is not None and self._writer is not None:
                self._writing = self._writer.submit(done.save)
        if done is not None and done.offsets:
            # If this one fails, the next covers it, and a restart only derives a little more again
            self.consumer.commit(offsets=self._positions(done), asynchronous=True)

    def _commit_everything(self) -> None:
        """A clean stop: wait until every row is delivered, then commit and save, in that order."""
        self._end_stretch(final=True)
        until = time.monotonic() + DELIVERED_WITHIN_S
        for producer in (self.producer, self.rollups):
            producer.flush(max(0.0, until - time.monotonic()))
        self._check(no_more_waiting=True)
        last = self.ended[-1]
        while self.ended:
            self._time(self.ended.popleft())
        commit(self.consumer, self._positions(last))
        if last.save is not None:
            last.save()

    def _time(self, stretch: Stretch) -> None:
        """The broker has all of it: how long after capture received what it's made from?"""
        now = time.time_ns()
        for received, records in stretch.received:
            self.delivered_ms.add((now - received) / 1e6, records)

    def _positions(self, stretch: Stretch) -> list[Any]:
        from confluent_kafka import TopicPartition

        return [TopicPartition(self.raw_topic, p, o) for p, o in stretch.offsets.items()]

    def _check(self, *, no_more_waiting: bool = False) -> None:
        """Rows that can't be delivered must stop the service before their offsets are committed:
        it starts again from the last commit and derives them again."""
        stretches = [*self.ended, self.stretch]
        lost = sum(s.lost for s in stretches)
        why = next((s.why for s in stretches if s.lost), "timed out")
        oldest = stretches[0]
        overdue = oldest.ended and time.monotonic() - oldest.ended > DELIVERED_WITHIN_S
        if no_more_waiting or (oldest.waiting and overdue):
            lost += sum(s.waiting for s in stretches)
        if lost:
            raise RuntimeError(f"{lost} derived rows not delivered; not committing: {why}")

    def _encoded(self, path: Path, *, final: bool) -> Callable[[], None] | None:
        """Encode the state here, before anything else changes it (a fraction of a second).
        Compressing and writing it comes later, on the writer thread while processing goes on.
        A save that comes due while the last one is still being written waits for the next
        second; the final one waits for it."""
        if self._writing is not None and not self._writing.done():
            if not final:
                return None
            self._writing.result()
        started = time.monotonic()
        [offset] = self.processed.values()  # one partition
        body = checkpoint.encode(self.raw_topic, offset, self.processor.state())
        paused = time.monotonic() - started
        self.last_saved = time.monotonic()

        def write() -> None:
            began = time.monotonic()
            try:
                size = checkpoint.write(path, body)
            except Exception:  # the next save tries again; the stale-checkpoint alert is the backstop
                self.save_errors += 1
                log.exception("checkpoint at offset %d not saved", offset)
                return
            wrote = time.monotonic() - began
            self.saves.append(
                {"seconds": round(paused + wrote, 2), "paused_seconds": round(paused, 3), "bytes": size}
            )
            self.saves_total += 1
            self.last_saved_unix = time.time()
            try:
                checkpoint.keep(path, self.last_saved_unix)
            except OSError:  # only the daily check of the store needs it, and it says so
                log.exception("couldn't hold on to the checkpoint at offset %d", offset)
            log.info(
                "checkpoint saved at offset %d: %d bytes; processing paused %.2f s, written in %.2f s",
                offset,
                size,
                paused,
                wrote,
            )

        return write

    def _publish(self, kind: str, row: dict[str, Any]) -> None:
        producer = self.rollups if kind in ROLLUPS else self.producer
        key = str(row.get("market") or row.get("conn") or row.get("lane", "")).encode()
        value = orjson.dumps(row)
        self.json_bytes[kind] = self.json_bytes.get(kind, 0) + len(value)
        while True:
            try:
                producer.produce(TOPICS[kind], key=key, value=value, on_delivery=self.stretch.answered)
                break
            except BufferError:  # the producer's queue is full: let it deliver, then retry
                producer.poll(0.1)
                self._check()
        self.stretch.waiting += 1  # before the answer: that only comes from poll() and flush()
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
            on_delivery=self.stretch.answered,
        )
        self.stretch.waiting += 1
        self.dead_letters += 1

"""The normalizer service: derived rows keyed by market, offsets committed after delivery."""

from __future__ import annotations

import re
from pathlib import Path
from types import SimpleNamespace

import orjson
import pytest

from pmrt import kafka
from pmrt.capture.frames import DATA, Record, pack
from pmrt.normalize import checkpoint, derived, service
from pmrt.normalize.derived import ROLLUPS, TOPICS
from pmrt.normalize.service import Normalizer

from .test_books import change
from .test_derived import message, snap

S = 1_000


class Raw:
    """A message of the raw topic: a round of records, here usually of one."""

    def __init__(self, conn: str, payload: bytes, recv_ms: int, offset: int, *more: tuple) -> None:
        frames = [(conn, payload, recv_ms), *more]
        self._offset = offset
        self._records = [
            Record(conn, "s1", offset + 1 + n, recv_ms * 1_000_000, DATA, payload)
            for n, (conn, payload, recv_ms) in enumerate(frames)
        ]

    def key(self) -> None:
        return None

    def value(self) -> bytes:
        return pack(self._records)

    def headers(self):
        return [("records", b"%d" % len(self._records))]

    def partition(self) -> int:
        return 3

    def offset(self) -> int:
        return self._offset

    def error(self) -> None:
        return None


THERE = SimpleNamespace(offset=lambda: 7)  # what the producer hears about a row that the broker has
NOWHERE = SimpleNamespace(offset=lambda: None)


class FakeProducer:
    def __init__(self, *, full_once: bool = False) -> None:
        self.queue: list[dict] = []
        self.delivered: list[dict] = []
        self.full_once = full_once
        self.polls = 0

    def produce(self, topic: str, **kwargs) -> None:
        if self.full_once:
            self.full_once = False
            raise BufferError("queue full")
        self.queue.append({"topic": topic, **kwargs})

    def poll(self, timeout: float = 0) -> int:
        self.polls += 1
        return self.deliver()

    def deliver(self, refused: str = "") -> int:
        """The broker takes what's queued, but for one topic's rows."""
        queued, self.queue = self.queue, []
        for row in queued:
            if row["topic"] == refused:
                row["on_delivery"]("UNKNOWN_TOPIC_OR_PART", NOWHERE)
            else:
                self.delivered.append(row)
                row["on_delivery"](None, THERE)
        return len(queued)

    def flush(self, timeout: float = 0) -> int:
        self.deliver()
        return 0


class FakeConsumer:
    def __init__(self, records: list[Raw], producer: FakeProducer) -> None:
        self.records = list(records)
        self.producer = producer
        self.commits: list[int] = []  # rows still queued in the producer at each commit
        self.subscribed: list[str] = []

    def subscribe(self, topics, on_assign=None) -> None:
        self.subscribed = topics

    def consume(self, num_messages: int, timeout: float) -> list[Raw]:
        out, self.records = self.records[:num_messages], self.records[num_messages:]
        return out

    def commit(self, offsets=None, asynchronous: bool = True) -> None:
        self.commits.append(len(self.producer.queue))
        self.offsets = offsets


def trade(ts: int) -> bytes:
    return orjson.dumps(
        {
            "event_type": "last_trade_price",
            "market": "m",
            "asset_id": "a",
            "price": "0.42",
            "size": "10",
            "side": "BUY",
            "timestamp": str(ts),
            "transaction_hash": "0xabc",
        }
    )


def run(records: list[Raw], producer: FakeProducer) -> tuple[Normalizer, FakeConsumer]:
    consumer = FakeConsumer(records, producer)
    normalizer = Normalizer(consumer, producer, commit_every_s=0)
    normalizer.run(lambda: not consumer.records)
    return normalizer, consumer


def test_rows_go_to_their_topics_keyed_by_market_and_commits_follow_delivery():
    producer = FakeProducer()
    normalizer, consumer = run(
        [
            Raw("c0", snap("a", 1 * S), 1 * S, 0),
            Raw("c0", message(2 * S, change("a", 11, "BUY", "0.41", "7", "0.41", "0.42")), 2 * S, 1),
            Raw("c0", trade(3 * S), 3 * S, 2),
        ],
        producer,
    )
    topics = {row["topic"] for row in producer.delivered}
    assert {"pm.tob.v1", "pm.trades.v1", "pm.depth_1m.v1"} <= topics
    assert {row["key"] for row in producer.delivered if row["topic"] != "pm.coverage_1m.v1"} == {b"m"}
    assert {row["key"] for row in producer.delivered if row["topic"] == "pm.coverage_1m.v1"} == {b"0"}  # lane
    assert consumer.subscribed == ["pm.raw.v1"]
    assert consumer.commits and all(queued == 0 for queued in consumer.commits)  # delivered first
    assert normalizer.records == 3 and normalizer.published == len(producer.delivered)
    tob = [orjson.loads(r["value"]) for r in producer.delivered if r["topic"] == "pm.tob.v1"]
    assert tob[-1]["bid"] == 410_000 and tob[-1]["bid_size"] == 7.0
    assert normalizer.json_bytes["tob"] == sum(
        len(r["value"]) for r in producer.delivered if "tob" in r["topic"]
    )


def test_unreadable_frames_go_to_the_dead_letter_topic_with_their_offset():
    producer = FakeProducer()
    normalizer, _ = run([Raw("c4", b"{not json", 1 * S, 41)], producer)
    [dead] = [row for row in producer.delivered if row["topic"] == "pm.dlq.v1"]
    headers = dict(dead["headers"])
    assert dead["value"] == b"{not json"
    assert headers["source"] == b"normalizer" and headers["conn"] == b"c4"
    assert headers["raw"] == b"pm.raw.v1/3/41"
    assert normalizer.dead_letters == 1


def test_a_round_gives_the_rows_its_frames_would_one_by_one():
    update = message(2 * S, change("a", 11, "BUY", "0.41", "7", "0.41", "0.42"))
    frames = [("c0", snap("a", 1 * S), 1 * S), ("c0", update, 2 * S), ("c0", b"{not json", 2 * S)]
    frames += [("c0", trade(3 * S), 3 * S), ("c0", trade(3 * S), 3 * S)]  # two fills alike
    alone, together = FakeProducer(), FakeProducer()
    one_by_one, _ = run([Raw(*frame, n) for n, frame in enumerate(frames)], alone)
    normalizer, consumer = run([Raw(*frames[0], 0, *frames[1:])], together)

    def rows(producer: FakeProducer) -> list[tuple]:
        return [(r["topic"], r["value"]) for r in producer.delivered]

    assert rows(together) == rows(alone) and len({value for _, value in rows(together)}) == len(rows(alone))
    assert normalizer.records == one_by_one.records == 5
    assert normalizer.lag_ms.total == 5 and normalizer.processed == {3: 1}  # one message further
    assert [o.offset for o in consumer.offsets] == [1]


def test_a_message_capture_didnt_write_goes_to_the_dead_letter_topic():
    producer = FakeProducer()
    strange = Raw("c0", b"", 1 * S, 7)
    strange.value = lambda: b"something else entirely, and longer than a header"
    normalizer, _ = run([strange, Raw("c0", trade(3 * S), 3 * S, 8)], producer)
    [dead] = [row for row in producer.delivered if row["topic"] == "pm.dlq.v1"]
    assert dead["value"] == strange.value() and b"round" in dict(dead["headers"])["reason"]
    assert normalizer.records == 1 and normalizer.processed == {3: 9}


def test_a_full_producer_queue_is_drained_then_the_row_is_sent_once():
    producer = FakeProducer(full_once=True)
    normalizer, _ = run([Raw("c0", trade(3 * S), 3 * S, 0)], producer)
    trades = [row for row in producer.delivered if row["topic"] == "pm.trades.v1"]
    assert len(trades) == 1 and producer.polls >= 1
    assert normalizer.published == len(producer.delivered)


class RefusingProducer(FakeProducer):
    """A broker without one of the topics: its rows fail, and leave the queue like the rest."""

    def deliver(self, refused: str = "pm.tob.v1") -> int:
        return super().deliver(refused)


def test_offsets_behind_a_row_the_broker_refused_are_never_committed():
    producer = RefusingProducer()
    consumer = FakeConsumer(
        [
            Raw("c0", snap("a", 1 * S), 1 * S, 0),
            Raw("c0", message(2 * S, change("a", 11, "BUY", "0.41", "7", "0.41", "0.42")), 2 * S, 1),
        ],
        producer,
    )
    normalizer = Normalizer(consumer, producer, commit_every_s=0)
    with pytest.raises(RuntimeError, match="1 derived rows not delivered; not committing: UNKNOWN_TOPIC"):
        normalizer.run(lambda: not consumer.records)
    assert not consumer.commits


def test_nor_are_they_behind_a_row_that_is_only_said_to_be_there():
    """librdkafka's issue 5728: refused by a broker that's still starting, and reported as delivered,
    because a later one was taken. Only the offset is missing."""

    class StillStarting(FakeProducer):
        def deliver(self, refused: str = "") -> int:
            queued, self.queue = self.queue, []
            for row in queued:
                row["on_delivery"](None, NOWHERE if row is queued[0] else THERE)
            return len(queued)

    producer = StillStarting()
    consumer = FakeConsumer(updates(3), producer)
    with pytest.raises(RuntimeError, match=r"1 derived rows not delivered.*without an offset"):
        Normalizer(consumer, producer, commit_every_s=0).run(lambda: not consumer.records)
    assert not consumer.commits


class SlowBroker(FakeProducer):
    """Takes nothing in until it's told to."""

    def poll(self, timeout: float = 0) -> int:
        return 0


def updates(n: int) -> list[Raw]:
    first = [Raw("c0", snap("a", 1 * S), 1 * S, 0)]
    return first + [
        Raw("c0", message((1 + i) * S, change("a", 10 + i, "BUY", "0.41", str(i), "0.41", "0.42")), S, i)
        for i in range(1, n)
    ]


def test_processing_goes_on_while_the_broker_takes_its_time():
    producer = SlowBroker()
    consumer = FakeConsumer(updates(6), producer)
    seen = []

    def one_at_a_time(num_messages, timeout):
        records = consumer.records
        seen.append((6 - len(records), [o.offset for o in consumer.offsets] if consumer.commits else None))
        if len(records) == 2:  # four done, and only now the broker has their rows
            producer.deliver()
        out, consumer.records = records[:1], records[1:]
        return out

    consumer.consume = one_at_a_time
    normalizer = Normalizer(consumer, producer, commit_every_s=0)
    normalizer.run(lambda: not consumer.records)
    # The first frame, a snapshot, gives no rows. After it, nothing was committed while rows
    # were on their way, and the processing didn't wait for them.
    assert seen == [(0, None), (1, [1]), (2, [1]), (3, [1]), (4, [1]), (5, [4])]
    assert [o.offset for o in consumer.offsets] == [6] and normalizer.records == 6  # the clean stop


def test_a_checkpoint_waits_for_the_rows_before_it(tmp_path):
    producer = SlowBroker()
    consumer = FakeConsumer(updates(3), producer)
    path = tmp_path / "checkpoint.gz"
    saved = []

    def one_at_a_time(num_messages, timeout):
        saved.append(path.exists())
        out, consumer.records = consumer.records[:1], consumer.records[1:]
        return out

    consumer.consume = one_at_a_time
    normalizer = Normalizer(consumer, producer, commit_every_s=0, checkpoint_path=path, checkpoint_every_s=0)
    normalizer.run(lambda: not consumer.records)
    assert saved == [False] * 3 and not normalizer.save_errors
    assert checkpoint.load(path, "pm.raw.v1")["offset"] == 3  # the clean stop waited for all of it


def test_rows_the_broker_never_takes_stop_the_service_before_a_commit(monkeypatch):
    monkeypatch.setattr(service, "DELIVERED_WITHIN_S", 0.0)
    producer = SlowBroker()
    producer.flush = lambda timeout: len(producer.queue)
    consumer = FakeConsumer(updates(3), producer)
    normalizer = Normalizer(consumer, producer, commit_every_s=0)
    with pytest.raises(RuntimeError, match=r"\d+ derived rows not delivered; not committing: timed out"):
        normalizer.run(lambda: not consumer.records)
    assert not consumer.commits


def over_a_minute() -> list[Raw]:
    """A book that changes in one minute and again in the next, and a trade."""
    first, second = 2 * S, 70 * S
    return [
        Raw("c0", snap("a", 1 * S), 1 * S, 0),
        Raw("c0", message(first, change("a", 11, "BUY", "0.41", "7", "0.41", "0.42")), first, 1),
        Raw("c0", trade(3 * S), 3 * S, 2),
        Raw("c0", message(second, change("a", 12, "BUY", "0.41", "9", "0.41", "0.42")), second, 3),
    ]


def test_rollups_have_a_producer_of_their_own_and_commits_wait_for_both():
    live, bulk = FakeProducer(), SlowBroker()
    consumer = FakeConsumer(over_a_minute(), live)
    normalizer = Normalizer(consumer, live, rollups=bulk, commit_every_s=0)
    committed_while_waiting = []

    def stop() -> bool:
        if consumer.commits:
            committed_while_waiting.append([o.offset for o in consumer.offsets])
        return not consumer.records

    consume = consumer.consume
    consumer.consume = lambda num_messages, timeout: consume(1, timeout)
    normalizer.run(stop)
    rolled_up = {TOPICS[kind] for kind in ROLLUPS}
    assert {row["topic"] for row in live.delivered} == {"pm.tob.v1", "pm.trades.v1"}
    assert {"pm.depth_1m.v1", "pm.coverage_1m.v1"} <= {row["topic"] for row in bulk.delivered} <= rolled_up
    # The first minute's rollups came with the fourth message, and the broker had none of them:
    # nothing behind them was committed until the clean stop delivered them
    assert max(committed_while_waiting) == [3]
    assert [o.offset for o in consumer.offsets] == [4] and not bulk.queue


def test_how_long_until_the_broker_had_every_row_counts_every_record():
    producer = FakeProducer()
    normalizer, _ = run(over_a_minute(), producer)
    assert normalizer.delivered_ms.total == normalizer.lag_ms.total == normalizer.records == 4


def test_a_queue_the_broker_never_empties_stops_the_service(monkeypatch):
    class Full(SlowBroker):
        def produce(self, topic: str, **kwargs) -> None:
            if len(self.queue) == 1:
                raise BufferError("Local: Queue full")
            super().produce(topic, **kwargs)

    monkeypatch.setattr(service, "DELIVERED_WITHIN_S", 0.0)
    producer = Full()
    consumer = FakeConsumer(updates(4), producer)
    consume = consumer.consume
    consumer.consume = lambda num_messages, timeout: consume(1, timeout)
    with pytest.raises(RuntimeError, match="not delivered; not committing: timed out"):
        Normalizer(consumer, producer, commit_every_s=0).run(lambda: not consumer.records)


def test_after_an_error_nothing_more_is_committed_or_saved(tmp_path):
    """The state may hold half of the round that failed."""
    producer = FakeProducer()
    consumer = FakeConsumer(over_a_minute(), producer)
    path = tmp_path / "checkpoint.gz"
    normalizer = Normalizer(consumer, producer, checkpoint_path=path)
    trade_event = normalizer.processor.record

    def fails(conn, kind, payload, *more, **named):
        if b"last_trade_price" in payload:
            raise KeyError("a bug")
        return trade_event(conn, kind, payload, *more, **named)

    normalizer.processor.record = fails
    with pytest.raises(KeyError):
        normalizer.run(lambda: not consumer.records)
    assert not consumer.commits and not path.exists()


def test_the_broker_makes_every_derived_topic_on_a_fresh_host():
    """The services create the ones that are missing (pmrt.kafka), with the same settings."""
    script = (Path(__file__).resolve().parents[2] / "docker/redpanda/start.sh").read_text()
    [made] = re.findall(r"^for topic in (pm\.trades\.v1.*?); do$", script, re.M | re.S)
    assert set(made.replace("\\", " ").split()) == set(derived.TOPICS.values())
    assert f"-p {kafka.DERIVED_PARTITIONS} -r 1" in script
    assert f"DERIVED_RETENTION_MS:-{kafka.DERIVED_CONFIG['retention.ms']}" in script


def test_identical_trades_in_separate_records_are_two_trades_and_replay_the_same():
    def ids():
        producer = FakeProducer()
        normalizer, _ = run(
            [Raw("c0", trade(3 * S), 3 * S, 0), Raw("c0", trade(3 * S), 3 * S + 40, 1)], producer
        )
        rows = [orjson.loads(r["value"]) for r in producer.delivered if r["topic"] == "pm.trades.v1"]
        assert normalizer.processor.counts["trades.identical.same_bytes"] == 1
        return [row["id"] for row in rows]

    first = ids()
    assert len(first) == 2 and first[0] != first[1]  # two maker fills, not one trade sent twice
    assert ids() == first  # the same raw records give the same ids


def test_the_lag_histogram_reports_bucket_bounds():
    from pmrt.normalize.service import LagHistogram

    h = LagHistogram()
    for ms in [3] * 90 + [40] * 9 + [700]:
        h.add(ms)
    assert h.summary() == {"p50": 5, "p90": 5, "p99": 50, "p99.9": 750}

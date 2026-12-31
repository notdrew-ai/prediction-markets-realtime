"""Capture against a local fake of the market channel: numbering, reconnects,
subscribe operations, the sink's overflow, and the verifier's checks."""

from __future__ import annotations

import asyncio
import itertools
import json
import threading
import time
from types import SimpleNamespace
from typing import Any
from unittest import mock

import pytest
from confluent_kafka import KafkaError, KafkaException
from prometheus_client import generate_latest

from pmrt import measure
from pmrt.capture import sinks, sockets
from pmrt.capture.__main__ import StoppedError, gamma
from pmrt.capture.connection import Connection, operation_message, subscribe_message
from pmrt.capture.frames import CONTROL, DATA, Session, pack, read
from pmrt.capture.metrics import Metrics
from pmrt.capture.service import CaptureService, Markets, plan
from pmrt.capture.sinks import KafkaSink, MemorySink
from pmrt.verify_raw import Check, compare

from .fakes import FakeMarketChannel, FakeMessage, FakeProducer

FAST = {"backoff_s": (0.05, 0.1), "heartbeat_s": 0.05, "pong_timeout_s": 5.0}


def events(records, kind=CONTROL):
    return [json.loads(r.payload)["event"] for r in records if r.kind == kind]


async def run_until(conn_or_service, stop: asyncio.Event, predicate, timeout=5.0):
    task = asyncio.create_task(conn_or_service.run(stop))
    try:
        async with asyncio.timeout(timeout):
            while not predicate():
                await asyncio.sleep(0.01)
    finally:
        stop.set()
        await asyncio.wait_for(task, timeout=5)


# --- records -------------------------------------------------------------------------


def test_session_numbers_data_and_control_records_in_one_sequence():
    session = Session("c001", clock_ns=lambda: 42)
    a = session.control("connected", tokens=2)
    b = session.data(b'[{"event_type":"book"}]', recv_ns=7)
    c = session.data(b"{}")
    assert [r.seq for r in (a, b, c)] == [1, 2, 3]
    assert (a.kind, b.kind) == (CONTROL, DATA)
    assert b.recv_ns == 7 and c.recv_ns == 42
    assert session.data_records == 2
    assert {r.session for r in (a, b, c)} == {session.id}


def test_protocol_messages():
    assert json.loads(subscribe_message(["t1", "t2"])) == {
        "assets_ids": ["t1", "t2"],
        "type": "market",
    }
    assert json.loads(operation_message(["t3"], "unsubscribe")) == {
        "assets_ids": ["t3"],
        "operation": "unsubscribe",
    }


# --- one connection ------------------------------------------------------------------


def test_connection_records_every_frame_unparsed_and_ignores_pongs():
    async def scenario():
        sink = MemorySink()
        async with FakeMarketChannel(updates=3) as server:
            conn = Connection("c000", ["t1", "t2"], sink, url=server.url, **FAST)
            stop = asyncio.Event()
            # wait for frames and a few heartbeats
            await run_until(conn, stop, lambda: len(sink.records) >= 6 and len(server.received) >= 4)
            return sink, server

    sink, server = asyncio.run(scenario())
    data = [r for r in sink.records if r.kind == DATA]
    assert len(data) == 4  # 1 snapshot frame + 3 updates; PONGs are not recorded
    assert json.loads(data[0].payload)[0]["asset_id"] == "t1"
    assert all(isinstance(r.payload, bytes) for r in data)
    assert events(sink.records)[:2] == ["connected", "subscribed"]
    assert events(sink.records)[-1] == "closed"
    assert [r.seq for r in sink.records] == list(range(1, len(sink.records) + 1))
    assert server.messages()[0] == {
        "assets_ids": ["t1", "t2"],
        "type": "market",
    }
    assert sum(1 for _, text in server.received if text == "PING") >= 1


def test_server_close_starts_a_new_session_and_resubscribes_everything():
    async def scenario():
        sink = MemorySink()
        async with FakeMarketChannel(updates=2, close_first=True) as server:
            conn = Connection("c000", ["t1"], sink, url=server.url, **FAST)
            stop = asyncio.Event()
            await run_until(conn, stop, lambda: server.sessions >= 2 and len(server.messages()) >= 2)
            return sink, server, conn

    sink, server, conn = asyncio.run(scenario())
    sessions = list(dict.fromkeys(r.session for r in sink.records))
    assert len(sessions) >= 2
    for session in sessions:
        seqs = [r.seq for r in sink.records if r.session == session]
        assert seqs == list(range(1, len(seqs) + 1))
    first = [r for r in sink.records if r.session == sessions[0]]
    closed = json.loads(first[-1].payload)
    assert closed["event"] == "closed" and closed["reason"].startswith("1001")
    assert [m["assets_ids"] for m in server.messages(lambda m: m.get("type") == "market")][:2] == [
        ["t1"],
        ["t1"],
    ]
    assert conn.finished_sessions[0]["last_seq"] == first[-1].seq


def test_add_and_remove_tokens_on_an_open_connection():
    async def scenario():
        sink = MemorySink()
        async with FakeMarketChannel(updates=0) as server:
            conn = Connection("c000", ["t1"], sink, url=server.url, **FAST)
            stop = asyncio.Event()
            task = asyncio.create_task(conn.run(stop))
            await asyncio.wait_for(server.subscribed.wait(), 5)
            assert conn.add(["t1", "t2", "t3"]) == ["t2", "t3"]
            assert conn.remove(["t1", "t9"]) == ["t1"]
            await asyncio.sleep(0.2)
            stop.set()
            await asyncio.wait_for(task, 5)
            return sink, server, conn

    sink, server, conn = asyncio.run(scenario())
    ops = server.messages(lambda m: "operation" in m)
    assert ops == [
        {"assets_ids": ["t2", "t3"], "operation": "subscribe"},
        {"assets_ids": ["t1"], "operation": "unsubscribe"},
    ]
    assert list(conn.tokens) == ["t2", "t3"]
    assert events(sink.records)[2:4] == ["subscribe", "unsubscribe"]
    # The normalizer drops books by these lists: the whole set at connect, and what left.
    controls = [json.loads(r.payload) for r in sink.records if r.kind == CONTROL]
    assert controls[1] == {"event": "subscribed", "tokens": 1, "assets": ["t1"]}
    assert controls[3] == {"event": "unsubscribe", "tokens": 1, "total": 2, "assets": ["t1"]}


def session_reason(script, **kwargs):
    """Why the first session ended, and the data it delivered, with the server doing ``script``."""

    async def scenario():
        sink = MemorySink()
        async with FakeMarketChannel(script=script) as server:
            conn = Connection("c000", ["t1"], sink, url=server.url, **{**FAST, **kwargs})
            await run_until(conn, asyncio.Event(), lambda: conn.finished_sessions)
            return sink, conn

    sink, conn = asyncio.run(scenario())
    first = conn.finished_sessions[0]
    data = [r.payload for r in sink.records if r.kind == DATA and r.session == first["session"]]
    assert first["last_seq"] == len([r for r in sink.records if r.session == first["session"]])
    return first["reason"], data


def test_a_message_split_over_frames_is_one_record_and_a_big_one_arrives_whole():
    big = "x" * 1_000_000  # a snapshot of a whole connection has reached 905 KB

    async def script(ws):
        async def parts():
            for part in ('{"a":', "1", "}"):
                yield part

        await ws.send(parts())
        await ws.ping()  # answered by the library, and not a record
        await ws.send(big)
        await ws.close(1000)

    reason, data = session_reason(script)
    assert reason == "1000"
    assert data == [b'{"a":1}', big.encode()]


def test_why_a_session_ended():
    async def custom_code(ws):
        await ws.close(4321, "come back later")

    async def dropped(ws):
        ws.transport.abort()

    async def too_big(ws):
        await ws.send("y" * 2_000)
        await ws.wait_closed()

    assert session_reason(custom_code) == ("4321 come back later", [])
    assert session_reason(dropped) == ("1006", [])
    assert session_reason(too_big, max_size=1_000)[0].startswith("1009 ")


def test_a_refused_connection_says_why_and_keeps_trying():
    async def scenario():
        async with FakeMarketChannel() as server:
            url = server.url
        conn = Connection("c000", ["t1"], MemorySink(), url=url, **FAST)  # nobody listens there now
        await run_until(conn, asyncio.Event(), lambda: sum(conn.closes.values()) >= 2)
        return conn

    conn = asyncio.run(scenario())
    assert set(conn.closes) == {"ConnectionRefusedError"} and conn.sessions == 0


def test_an_http_error_instead_of_a_websocket():
    async def scenario():
        async def refuse(reader, writer):
            await reader.readuntil(b"\r\n\r\n")
            writer.write(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
            await writer.drain()
            writer.close()

        server = await asyncio.start_server(refuse, "127.0.0.1", 0)
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        conn = Connection("c000", ["t1"], MemorySink(), url=url, **FAST)
        async with server:
            await run_until(conn, asyncio.Event(), lambda: conn.closes)
        return conn

    assert "http 503" in asyncio.run(scenario()).closes


def test_no_pong_closes_and_reconnects():
    async def scenario():
        sink = MemorySink()
        async with FakeMarketChannel(updates=0, pong=False) as server:
            conn = Connection(
                "c000",
                ["t1"],
                sink,
                url=server.url,
                backoff_s=(0.05, 0.1),
                heartbeat_s=0.05,
                pong_timeout_s=0.2,
            )
            stop = asyncio.Event()
            await run_until(conn, stop, lambda: server.sessions >= 2)
            return conn, sink

    conn, sink = asyncio.run(scenario())
    assert "4000 no PONG, nothing arrived" in conn.closes
    # The gap began when the last frame came in, not when capture gave up on the connection
    records = sink.records
    closed = next(n for n, r in enumerate(records) if b'"closed"' in r.payload)
    last = max(r.recv_ns for r in records[:closed] if r.kind == DATA)
    assert json.loads(records[closed].payload)["last_recv_ns"] == last
    assert records[closed].recv_ns - last > 100_000_000


def closed_for(script):
    """Why a connection whose server never answers a PING was closed."""

    async def scenario():
        async with FakeMarketChannel(pong=False, script=script) as server:
            conn = Connection(
                "c000", ["t1"], MemorySink(), url=server.url, heartbeat_s=0.05, pong_timeout_s=1.0
            )
            await run_until(conn, asyncio.Event(), lambda: conn.closes)
        return set(conn.closes) - {"stopped"}

    return asyncio.run(scenario())


def test_a_connection_that_sends_everything_but_pongs_is_told_apart():
    async def frames(ws):
        while True:
            await ws.send("[]")
            await asyncio.sleep(0.02)

    assert closed_for(frames) == {"4000 no PONG, but other frames"}


def test_packets_that_never_make_a_frame_are_told_apart():
    """What a capture too slow to read would look like: the kernel has packets, capture nothing."""

    async def trickle(ws):
        ws.transport.write(b"\x82\x7f" + (1 << 20).to_bytes(8, "big"))  # a binary frame of 1 MB, unfinished
        while not ws.transport.is_closing():
            ws.transport.write(b".")
            await asyncio.sleep(0.02)

    assert closed_for(trickle) == {"4000 no PONG, packets not read"}


def test_a_pong_counts_as_hearing_from_a_quiet_connection():
    async def scenario():
        sink = MemorySink()
        async with FakeMarketChannel(updates=0) as server:  # one snapshot, then only PONGs
            conn = Connection("c000", ["t1"], sink, url=server.url, heartbeat_s=0.05)
            await run_until(conn, asyncio.Event(), lambda: sum(t == "PING" for _, t in server.received) > 3)
        return sink.records

    *before, closed = asyncio.run(scenario())
    last = max(r.recv_ns for r in before if r.kind == DATA)
    assert last < json.loads(closed.payload)["last_recv_ns"] <= closed.recv_ns


# --- the sink ------------------------------------------------------------------------


def sent_by(producer: FakeProducer) -> list[list[int]]:
    """The numbers of the records in each message the broker has."""
    return [[seq for *_, seq in read(FakeMessage(sent))] for sent in producer.delivered]


class SlowProducer(FakeProducer):
    """A broker that answers when it's told to, oldest message first."""

    def __init__(self) -> None:
        super().__init__(capacity=100)
        self.answers = 0

    def poll(self, timeout: float = 0) -> int:
        answered, self.answers = self.queue[: self.answers], 0
        del self.queue[: len(answered)]
        for message in answered:
            self.delivered.append(message)
            message["on_delivery"](None, FakeMessage(message))
        return len(answered)


def past_the_first(producer: FakeProducer, **kwargs: Any) -> tuple[KafkaSink, Session]:
    """A sink whose first message the broker has, so that several may be on their way."""
    sink, session = KafkaSink(producer, "pm.raw.v1", message_ms=0, **kwargs), Session("c000")
    sink.send(session.data(b"x"))
    sink.end_round()
    producer.answers = 1  # for a slow one
    sink.poll()
    return sink, session


def test_records_wait_50_ms_for_others_to_travel_with(monkeypatch):
    clock = SimpleNamespace(monotonic=lambda: clock.now, now=100.0)
    monkeypatch.setattr(sinks, "time", clock)
    producer = FakeProducer()
    sink = KafkaSink(producer, "pm.raw.v1")
    session = Session("c000")
    for ms in (0, 20, 49):
        clock.now = 100.0 + ms / 1000
        sink.send(session.data(b"x"))
        sink.end_round()
    assert producer.queue == []
    clock.now = 100.051
    sink.end_round()
    sink.poll()
    assert sent_by(producer) == [[1, 2, 3]]


def test_with_five_messages_on_their_way_the_next_one_grows_instead():
    producer = SlowProducer()
    sink, session = past_the_first(producer)
    for _ in range(8):
        sink.send(session.data(b"x"))
        sink.end_round()
    assert len(producer.queue) == sink.stats()["messages_on_the_way"] == 5
    assert sink.stats()["overflow_bytes"] == 0  # it isn't behind by a whole message yet
    producer.answers = 1
    sink.end_round()
    assert len(producer.queue) == 5
    producer.answers = 5
    sink.poll()
    assert sent_by(producer) == [[1], [2], [3], [4], [5], [6], [7, 8, 9]]
    assert sink.stats()["messages_on_the_way"] == 0


class StillStarting(FakeProducer):
    """librdkafka and a broker that has only just started. The broker isn't ready for the first
    messages, and takes the last one that's on its way. From its success librdkafka concludes that the
    others are there as well, and says so, only without an offset (its issue 5728)."""

    def __init__(self) -> None:
        super().__init__(capacity=100)

    def poll(self, timeout: float = 0) -> int:
        *refused, taken = self.queue if self.queue and not self.delivered else [None]
        if taken is None:
            return super().poll(timeout)
        self.queue = []
        self.delivered.append(taken)
        for message in refused:
            message["on_delivery"](None, FakeMessage(message, offset=None))
        taken["on_delivery"](None, FakeMessage(taken))
        return len(refused) + 1


def test_the_first_message_goes_alone_so_a_broker_thats_still_starting_loses_nothing():
    producer = StillStarting()
    deliver, producer.poll = producer.poll, lambda timeout=0: 0
    sink = KafkaSink(producer, "pm.raw.v1", message_ms=0)
    session = Session("c000")
    for _ in range(4):
        sink.send(session.data(b"x"))
        sink.end_round()
    assert len(producer.queue) == 1  # the broker hasn't answered: the rest waits
    producer.poll = deliver
    assert sink.flush(1.0) == 0
    assert sent_by(producer) == [[1], [2, 3, 4]] and sink.broken is None


def test_a_message_without_an_offset_isnt_there_so_capture_starts_again(monkeypatch, caplog):
    monkeypatch.setattr(KafkaSink, "_room", lambda self: self.on_the_way < 5)  # as before ADR 0041
    producer = StillStarting()
    deliver, producer.poll = producer.poll, lambda timeout=0: 0
    sink = KafkaSink(producer, "pm.raw.v1", message_ms=0)
    session = Session("c000")
    for _ in range(3):
        sink.send(session.data(b"x"))
        sink.end_round()
    producer.poll = deliver
    sink.poll()
    assert sent_by(producer) == [[3]]
    assert sink.stats()["failed"] == 2 and sink.stats()["delivered"] == 1
    assert sink.broken == "reported as delivered, but without an offset"
    assert "delivery failed for 1 records, from c000 seq 1 on: reported as delivered" in caplog.text


def test_full_messages_wait_in_memory_for_a_slow_broker_and_keep_their_order():
    producer = SlowProducer()
    sink, session = past_the_first(producer)
    for _ in range(5):
        sink.send(session.data(b"x"))
        sink.end_round()
    for _ in range(7):  # a resubscribe's snapshots: three of them fill a message
        sink.send(session.data(b"x" * 900_000))
    sink.end_round()
    stats = sink.stats()
    assert stats["overflow_records"] == 6 and stats["max_overflow_bytes_seen"] == stats["overflow_bytes"]
    for _ in range(4):
        producer.answers = 2
        sink.end_round()
    assert sent_by(producer) == [[1], [2], [3], [4], [5], [6], [7, 8, 9], [10, 11, 12], [13]]
    assert sink.stats()["overflow_bytes"] == 0 and sink.stats()["delivered"] == 13


def test_flush_delivers_what_waits_and_says_what_it_couldnt():
    producer = SlowProducer()
    sink, session = past_the_first(producer)
    for _ in range(5):
        sink.send(session.data(b"x"))
        sink.end_round()
    sink.send(session.data(b"x"))
    assert sink.flush(0.01) == 6  # the last one only just became a message
    answer = producer.poll

    def one_by_one(timeout: float = 0) -> int:
        producer.answers = 1
        return answer(timeout)

    producer.poll = one_by_one
    assert sink.flush(5.0) == 0 and sink.stats()["delivered"] == 7


def test_a_round_leaves_as_one_message():
    producer = FakeProducer()
    heard = []
    sink = KafkaSink(producer, "pm.raw.v1", message_ms=0, on_delivery=lambda first: heard.append(first.seq))
    a, b = Session("c000"), Session("c001")
    records = [a.control("connected"), b.data(b'{"n":1}', 5), a.data(b"", 7), b.data("\u00e9".encode(), 9)]
    for record in records:
        sink.send(record)
    assert producer.queue == []  # nothing leaves before the round is over
    sink.end_round()
    sink.end_round()  # nothing came in since
    sink.poll()
    [message] = producer.delivered
    assert message["headers"] == [("records", b"4")] and "key" not in message
    assert read(FakeMessage(message)) == [
        (r.conn, r.kind, r.payload, r.recv_ns, r.session, r.seq) for r in records
    ]
    assert heard == [1] and sink.stats()["delivered"] == 4


def test_a_full_message_doesnt_wait_for_the_round_to_end():
    producer = FakeProducer(capacity=10)
    sink = KafkaSink(producer, "pm.raw.v1")
    session = Session("c000")
    for _ in range(4):
        sink.send(session.data(b"x" * 900_000))  # a resubscribe's snapshots
    assert len(producer.queue) == 1
    assert sink.flush(1.0) == 0
    assert sent_by(producer) == [[1, 2, 3], [4]]


def test_kafka_sink_overflows_instead_of_blocking_and_keeps_order():
    producer = FakeProducer(capacity=2)  # the client's own queue is full first
    acked = []
    sink, session = past_the_first(producer, on_delivery=lambda first: acked.append(first.seq))
    producer.poll, deliver = lambda timeout=0: 0, producer.poll
    for _ in range(5):  # rounds of two records
        sink.send(session.data(b"x" * 10))
        sink.send(session.data(b"x" * 10))
        sink.end_round()
    assert sink.stats()["overflow_records"] == 2  # and the last two rounds are still together
    size = sink.stats()["overflow_bytes"]
    producer.poll = deliver
    assert sink.flush(1.0) == 0
    assert sent_by(producer) == [[1], [2, 3], [4, 5], [6, 7], [8, 9, 10, 11]]
    stats = sink.stats()
    assert stats.pop("max_overflow_bytes_seen") >= size
    assert stats == {
        "sent": 11,
        "delivered": 11,
        "failed": 0,
        "dropped": 0,
        "dropped_bytes": 0,
        "overflow_records": 0,
        "overflow_bytes": 0,
        "messages_on_the_way": 0,
    }
    assert acked == [1, 2, 4, 6, 8]


def test_kafka_sink_drops_past_its_limit_and_stops_at_a_failure(caplog):
    producer = FakeProducer(capacity=1)
    producer.poll, deliver = lambda timeout=0: 0, producer.poll
    session = Session("c000")
    sink = KafkaSink(producer, "pm.raw.v1", max_overflow_bytes=3 << 20)
    for _ in range(9):  # three full messages: one on its way, one that waits, one too many
        sink.send(session.data(b"y" * 800_000))
    stats = sink.stats()
    assert stats["dropped"] == 3 and stats["dropped_bytes"] == stats["overflow_bytes"] > 2_400_000
    producer.fail_next = True
    producer.poll = deliver
    assert sink.flush(1.0) == 1  # what comes after a message that isn't there stays here
    assert sink.stats()["failed"] == 3 and sink.stats()["delivered"] == 0
    assert sink.broken == "broker down"
    assert "delivery failed for 3 records, from c000 seq 1 on: broker down" in caplog.text


class LostItsPlace(FakeProducer):
    """The broker came back without a message that it had answered for. librdkafka hears that the next
    one is out of order, and gives up for good."""

    broken = False

    def poll(self, timeout: float = 0) -> int:
        if not self.broken:  # it raises that once ...
            self.broken = True
            out_of_order = KafkaError.OUT_OF_ORDER_SEQUENCE_NUMBER
            raise KafkaException(KafkaError(out_of_order, "Broker: out of order", fatal=True))
        self.fail_next = True  # ... and what was on its way fails after that
        return super().poll(timeout)

    def produce(self, topic: str, **kwargs: Any) -> None:
        if self.broken:
            raise KafkaException(KafkaError(KafkaError._FATAL, "Local: Fatal error"))
        super().produce(topic, **kwargs)


def test_a_client_that_gave_up_for_good_is_noticed():
    sink = KafkaSink(LostItsPlace(), "pm.raw.v1", message_ms=0)
    session = Session("c0")
    sink.send(session.data(b"[]"))
    sink.end_round()
    assert sink.broken is None
    sink.send(session.data(b"[]"))
    sink.end_round()  # hears about the first one
    assert sink.broken == "Broker: out of order"
    sink.send(session.data(b"[]"))
    began = time.monotonic()
    assert sink.flush(30) > 0  # there's nothing to wait for
    assert time.monotonic() - began < 1


def test_a_client_that_only_says_so_when_its_asked_to_send_is_noticed_too():
    producer = LostItsPlace()
    producer.broken = True
    sink = KafkaSink(producer, "pm.raw.v1", message_ms=0)
    sink.send(Session("c0").data(b"[]"))
    sink.end_round()
    assert sink.broken == "Local: Fatal error"


def test_capture_stops_when_it_cant_send_any_more():
    """Docker starts it again. Before, it went on for good with every connection failing in turn."""

    async def scenario():
        sink = MemorySink()
        async with FakeMarketChannel(updates=1) as server:
            service = CaptureService(
                sink, lambda: universe({"m1": ["a", "b"]}), url=server.url, connection_kwargs=FAST
            )
            stop = asyncio.Event()
            running = asyncio.create_task(service.run(stop))
            while not service.connections or not service.connections[0].frames:
                await asyncio.sleep(0.01)
            sink.broken = "Broker: out of order"
            await asyncio.wait_for(running, timeout=5)
            assert stop.is_set()

    asyncio.run(scenario())


def test_a_message_that_isnt_a_whole_round_is_refused():
    session = Session("c000")
    whole = pack([session.data(b"abc"), session.data(b"defg")])
    headers = [("records", b"2")]
    assert [payload for _, _, payload, *_ in read(FakeMessage({"value": whole, "headers": headers}))] == [
        b"abc",
        b"defg",
    ]
    for broken in (whole[:-1], whole + b"x", whole[:20], b"", b"{}", b"\xff" * 60):
        with pytest.raises(ValueError, match="round"):
            read(FakeMessage({"value": broken, "headers": headers}))
    # A record by itself, as they were before: with its number in the headers
    headers = [("session", b"s1"), ("seq", b"3"), ("recv_ns", b"11"), ("kind", b"data")]
    assert read(FakeMessage({"key": b"c000", "value": b"{}", "headers": headers})) == [
        ("c000", DATA, b"{}", 11, "s1", 3)
    ]
    for unusable in (None, headers[:3]):
        with pytest.raises(ValueError, match="header"):
            read(FakeMessage({"key": b"c000", "value": b"{}", "headers": unusable}))


# --- the service ---------------------------------------------------------------------


def universe(markets: dict[str, list[str]]) -> measure.Universe:
    tokens = [t for group in markets.values() for t in group]
    return measure.Universe(
        tokens=tokens,
        token_category={},
        token_market={t: m for m, group in markets.items() for t in group},
        market_slug={},
    )


def test_plan_keeps_each_market_on_one_connection():
    markets = Markets.from_universe(universe({"m1": ["a", "b"], "m2": ["c", "d"], "m3": ["e", "f"]}))
    shards = plan(markets, max_tokens=4)
    assert sorted(len(s) for s in shards) == [2, 4]
    for shard in shards:
        for pair in (("a", "b"), ("c", "d"), ("e", "f")):
            assert (pair[0] in shard) == (pair[1] in shard)


def test_service_subscribes_new_markets_and_unsubscribes_closed_ones():
    listings = [
        universe({"m1": ["a", "b"], "m2": ["c", "d"]}),
        universe({"m2": ["c", "d"], "m3": ["e", "f"], "m4": ["g", "h"]}),
    ]

    calls = iter([listings[0]] + [listings[1]] * 100)

    async def scenario():
        sink = MemorySink()
        async with FakeMarketChannel(updates=1) as server:
            service = CaptureService(
                sink,
                lambda: next(calls),
                max_tokens=4,
                refresh_s=0.3,
                stagger_s=0.0,
                url=server.url,
                connection_kwargs=FAST,
            )
            stop = asyncio.Event()
            await run_until(service, stop, lambda: service.refreshes >= 1, timeout=10)
            return sink, server, service

    _sink, server, service = asyncio.run(scenario())
    first = server.messages(lambda m: m.get("type") == "market")[0]["assets_ids"]
    assert first == ["a", "b", "c", "d"]
    ops = server.messages(lambda m: "operation" in m)
    assert {"assets_ids": ["a", "b"], "operation": "unsubscribe"} in ops
    assert {"assets_ids": ["e", "f"], "operation": "subscribe"} in ops
    # m4 no longer fits on the full connection, so a second one opened for it
    assert len(service.connections) == 2
    assert list(service.connections[1].tokens) == ["g", "h"]


def test_a_listing_with_thousands_of_new_markets_sends_each_connection_one_message():
    """The first listing after an update that captures more: what fits joins the open connections,
    in one message each, and the rest opens new ones, one after another, each subscribing once."""
    before = {f"m{n}": [f"{n}y", f"{n}n"] for n in range(8)}
    after = {f"m{n}": [f"{n}y", f"{n}n"] for n in range(2, 60)}  # 2 are gone, 52 are new
    calls = iter([universe(before)] + [universe(after)] * 100)

    async def scenario():
        async with FakeMarketChannel(updates=0) as server:
            service = CaptureService(
                MemorySink(),
                lambda: next(calls),
                max_tokens=20,
                refresh_s=0.3,
                stagger_s=0.05,
                url=server.url,
                connection_kwargs=FAST,
            )
            stop = asyncio.Event()

            def subscribed():
                return len(server.messages(lambda m: m.get("type") == "market")) >= 6

            await run_until(service, stop, lambda: service.refreshes >= 1 and subscribed(), timeout=10)
            return server, service

    server, service = asyncio.run(scenario())
    assert len(service.connections) == 6  # 116 tokens, 20 to a connection
    assert all(len(conn.tokens) <= 20 for conn in service.connections)
    held = [t for conn in service.connections for t in conn.tokens]
    assert sorted(held) == sorted(t for group in after.values() for t in group)
    for group in after.values():  # a market's tokens stay together
        assert len({conn.name for conn in service.connections if set(group) & set(conn.tokens)}) == 1

    ops = server.messages(lambda m: "operation" in m)
    assert [(m["operation"], len(m["assets_ids"])) for m in ops] == [("unsubscribe", 4), ("subscribe", 8)]
    opened = server.messages(lambda m: m.get("type") == "market")
    assert [len(m["assets_ids"]) for m in opened] == [16, 20, 20, 20, 20, 16]


def test_a_listing_is_due_from_when_the_last_one_began():
    """A listing takes minutes, and they shouldn't come on top of the five between two of them."""
    began: list[float] = []

    async def scenario():
        async with FakeMarketChannel(updates=0) as server:

            def fetch():
                began.append(time.monotonic())
                time.sleep(0.4 if len(began) < 4 else 1.2)  # the last one takes longer than there is
                return universe({"m1": ["a", "b"]})

            service = CaptureService(
                MemorySink(), fetch, refresh_s=1.0, stagger_s=0.0, url=server.url, connection_kwargs=FAST
            )
            await run_until(service, asyncio.Event(), lambda: len(began) >= 5, timeout=15)

    asyncio.run(scenario())
    waits = [after - before for before, after in itertools.pairwise(began)]
    assert waits[1:] == pytest.approx([1.0, 1.0, 1.4], abs=0.3)  # the first was the one it started with


def test_a_stop_doesnt_wait_for_a_listing(caplog):
    """A listing takes minutes, and it can be the first one or a later one."""

    async def scenario(listings):
        async with FakeMarketChannel(updates=0) as server:
            stop, listing = asyncio.Event(), threading.Event()

            def fetch():
                if listings:
                    return listings.pop(0)
                listing.set()
                while True:  # as a listing does it, page after page
                    get_json("https://gamma.example/markets", {})

            get_json = gamma(stop)
            service = CaptureService(
                MemorySink(), fetch, refresh_s=0.05, stagger_s=0.0, url=server.url, connection_kwargs=FAST
            )
            running = asyncio.create_task(service.run(stop))
            assert await asyncio.to_thread(listing.wait, 5)
            stop.set()
            await asyncio.wait_for(running, timeout=5)
            return service

    def page(url, params, sleep):
        sleep(60)  # it's been told to come back later

    with mock.patch.object(measure, "http_get_json", page):
        assert asyncio.run(scenario([])).connections == []
        assert len(asyncio.run(scenario([universe({"m1": ["a", "b"]})])).connections) == 1
    assert "refresh failed" not in caplog.text


def test_gamma_isnt_asked_once_capture_has_to_stop():
    async def scenario():
        stop = asyncio.Event()
        with mock.patch.object(measure, "http_get_json", return_value={"markets": []}) as asked:
            assert gamma(stop)("https://gamma.example/markets", {}, attempts=2) == {"markets": []}
            stop.set()
            with pytest.raises(StoppedError):
                gamma(stop)("https://gamma.example/markets", {}, attempts=2)
            assert asked.call_count == 1

    asyncio.run(scenario())


# --- the verifier --------------------------------------------------------------------


def records_for(session: Session, n: int):
    return [session.data(b"{}") for _ in range(n)]


def message(*records) -> FakeMessage:
    return FakeMessage({"value": pack(records), "headers": [("records", b"%d" % len(records))]})


def test_verifier_finds_gaps_repeats_and_compares_with_capture():
    check = Check()
    good, bad = Session("c000"), Session("c001")
    first, *others = records_for(good, 3)
    b = records_for(bad, 5)
    check.message(message(first, b[0], b[1]))
    check.message(message(b[1], *others, b[3], b[4]))  # 2 repeated, 3 missing
    summary = check.summary(
        {
            "sessions": [
                {"session": good.id, "last_seq": 3},
                {"session": bad.id, "last_seq": 5},
                {"session": "never-arrived", "last_seq": 4},
            ]
        }
    )
    assert summary["records"] == 8
    assert summary["missing_inside_sessions"] == 1
    assert summary["repeated"] == 1
    assert summary["against_capture"] == {
        "sessions_captured": 3,
        "records_numbered_by_capture": 12,
        "sessions_absent_from_broker": 1,
        "sessions_short": 1,
        "records_lost_between_capture_and_broker": 5,
    }


def test_verifier_counts_a_clean_run_as_zero_loss():
    check = Check()
    session = Session("c000")
    records = records_for(session, 4)
    check.message(message(*records[:3]))
    check.message(message(records[3]))
    result = compare(check, [{"session": session.id, "last_seq": 4}])
    assert result["records_lost_between_capture_and_broker"] == 0
    assert check.summary()["messages"] == 2 and check.summary()["unreadable_messages"] == 0
    check.message(FakeMessage({"value": b"something else", "headers": [("records", b"1")]}))
    assert check.summary()["unreadable_messages"] == 1


# --- what the kernel knows -------------------------------------------------------------


def test_packets_are_counted_over_every_socket_a_connection_had():
    """The kernel's counts start again with each one."""
    seen = []

    class Looking(MemorySink):
        """Looks at every record, so in both sessions, however fast they are."""

        def send(self, record):
            super().send(record)
            conn.look()
            seen.append((conn.sessions, conn.packets))

    async def scenario():
        nonlocal conn
        async with FakeMarketChannel(updates=5, close_first=True) as server:
            conn = Connection("c000", ["t1"], Looking(), url=server.url, backoff_s=(0.01, 0.01))
            await run_until(conn, asyncio.Event(), lambda: conn.sessions == 2 and conn.frames >= 12)

    conn = None
    asyncio.run(scenario())
    counts = [packets for _, packets in seen]
    first = max(packets for session, packets in seen if session == 1)
    assert counts == sorted(counts) and counts[-1] > first > 0
    assert conn.out_of_order == 0


def test_bytes_that_wait_to_be_read_are_seen():
    async def scenario():
        server = await asyncio.start_server(lambda r, w: w.write(b"x" * 1000), "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        _, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.transport.pause_reading()
        await asyncio.sleep(0.1)
        ws = SimpleNamespace(underlying_transport=writer.transport)
        seen = sockets.state(ws)
        writer.close()
        server.close()
        return seen, sockets.state(None)

    seen, nothing = asyncio.run(scenario())
    assert seen.packets == 1 and seen.unread == 1000 and 0 <= seen.packet_s < 1
    assert nothing is None


def test_packet_metrics_go_up_by_what_is_new():
    metrics = Metrics()
    metrics.packets(100, 2, 5000)
    metrics.packets(150, 2, 0)
    text = generate_latest(metrics.registry).decode()
    assert "pmrt_capture_packets_total 150.0" in text
    assert "pmrt_capture_packets_out_of_order_total 2.0" in text
    assert "pmrt_capture_unread_bytes 0.0" in text

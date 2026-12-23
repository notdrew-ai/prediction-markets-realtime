"""Capture against a local fake of the market channel: numbering, reconnects,
subscribe operations, the sink's overflow, and the verifier's checks."""

from __future__ import annotations

import asyncio
import json

from pmrt import measure
from pmrt.capture.connection import Connection, operation_message, subscribe_message
from pmrt.capture.frames import CONTROL, DATA, Session, parse_headers
from pmrt.capture.service import CaptureService, Markets, plan
from pmrt.capture.sinks import KafkaSink, MemorySink
from pmrt.verify_raw import Check, compare

from .fakes import FakeMarketChannel, FakeProducer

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
    headers = parse_headers(b.headers())
    assert headers == {"session": session.id, "seq": "2", "recv_ns": "7", "kind": "data"}


def test_protocol_messages():
    assert json.loads(subscribe_message(["t1", "t2"])) == {
        "assets_ids": ["t1", "t2"],
        "type": "market",
        "custom_feature_enabled": True,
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
        "custom_feature_enabled": True,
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
    assert any(reason.startswith("4000 no PONG") for reason in conn.closes)
    # The gap began when the last frame came in, not when capture gave up on the connection
    records = sink.records
    closed = next(n for n, r in enumerate(records) if b'"closed"' in r.payload)
    last = max(r.recv_ns for r in records[:closed] if r.kind == DATA)
    assert json.loads(records[closed].payload)["last_recv_ns"] == last
    assert records[closed].recv_ns - last > 100_000_000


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


def test_kafka_sink_overflows_instead_of_blocking_and_keeps_order():
    producer = FakeProducer(capacity=2)
    acked = []
    sink = KafkaSink(producer, "pm.raw.v1", on_delivery=lambda r: acked.append(r.seq), on_delivery_every=2)
    session = Session("c000")
    for i in range(5):
        sink.send(session.data(b"x" * 10, recv_ns=i))
    assert sink.stats()["overflow_records"] == 3
    sink.poll()  # delivers 2, then 2 more move from the overflow into the queue
    sink.poll()
    assert sink.flush(1.0) == 0
    assert [int(parse_headers(m["headers"])["seq"]) for m in producer.delivered] == [1, 2, 3, 4, 5]
    assert sink.stats() == {
        "sent": 5,
        "delivered": 5,
        "failed": 0,
        "dropped": 0,
        "dropped_bytes": 0,
        "overflow_records": 0,
        "overflow_bytes": 0,
        "max_overflow_bytes_seen": 30,
    }
    assert acked == [1, 3, 5]  # a sample: every second one
    assert producer.delivered[0]["key"] == b"c000"


def test_kafka_sink_drops_past_its_limit_and_counts_failures(caplog):
    producer = FakeProducer(capacity=1)
    sink = KafkaSink(producer, "pm.raw.v1", max_overflow_bytes=15)
    session = Session("c000")
    for _ in range(4):
        sink.send(session.data(b"y" * 10))
    stats = sink.stats()
    assert stats["dropped"] == 2 and stats["dropped_bytes"] == 20  # 1 queued, 1 in overflow
    producer.fail_next = True
    sink.flush(1.0)
    assert sink.stats()["failed"] == 1 and sink.stats()["delivered"] == 1
    assert "delivery failed for c000 seq 1: broker down" in caplog.text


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


# --- the verifier --------------------------------------------------------------------


def records_for(session: Session, n: int):
    return [session.data(b"{}") for _ in range(n)]


def test_verifier_finds_gaps_repeats_and_compares_with_capture():
    check = Check()
    good, bad = Session("c000"), Session("c001")
    for r in records_for(good, 3):
        check.add(r.conn.encode(), r.payload, parse_headers(r.headers()))
    bad_records = records_for(bad, 5)
    for r in [bad_records[0], bad_records[1], bad_records[1], bad_records[3], bad_records[4]]:
        check.add(r.conn.encode(), r.payload, parse_headers(r.headers()))  # 2 repeated, 3 missing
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
    for r in records_for(session, 4):
        check.add(r.conn.encode(), r.payload, parse_headers(r.headers()))
    result = compare(check, [{"session": session.id, "last_seq": 4}])
    assert result["records_lost_between_capture_and_broker"] == 0

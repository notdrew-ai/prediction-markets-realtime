"""Raw records to ClickHouse rows, through a real Redpanda and a real ClickHouse.

Skipped unless KAFKA_BROKERS and CLICKHOUSE_URL are set (CI starts both with compose).
The test writes raw records the way capture does into a fresh topic, runs the
normalizer and the sink in-process, and checks that every distinct derived row is
stored once, that a full redelivery changes nothing, and that an unreadable frame
lands on the dead-letter topic. Its events cross a quarter-hour boundary, so every
table gets rows. Its markets and tokens are random, so reruns against the same
database don't see each other.
"""

from __future__ import annotations

import os
import time
import uuid
from typing import Any

import orjson
import pytest

from pmrt.capture.frames import Session
from pmrt.kafka import client_config
from pmrt.normalize.derived import TOPICS
from pmrt.normalize.service import Normalizer
from pmrt.sink.clickhouse import DLQ_TOPIC, TABLE_FOR_TOPIC, ClickHouseHttp, Loader, apply_schema, run
from pmrt.verify_store import IDENTITY_SQL, Expected, compare
from pmrt.verify_store import stored as stored_fingerprints

from .test_redpanda import BROKERS, admin

CLICKHOUSE = os.environ.get("CLICKHOUSE_URL")
pytestmark = pytest.mark.skipif(
    not (BROKERS and CLICKHOUSE), reason="needs a broker and ClickHouse: set KAFKA_BROKERS and CLICKHOUSE_URL"
)
MIN = 60_000
QUARTER = 15 * MIN
# What makes a row the same row in each table (its sorting key; the id is made of it).
IDENTITY = {
    "pm.tob": lambda r: (r["asset_id"], r["ts"], r["epoch"] or "", r["seq"] or 0),
    "pm.depth_1m": lambda r: (r["asset_id"], r["minute"]),
    "pm.books_15m": lambda r: (r["asset_id"], r["at"]),
}


@pytest.fixture
def raw_topic():
    from confluent_kafka.admin import NewTopic

    name = f"test.raw.{uuid.uuid4().hex[:8]}"
    client = admin()
    client.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])[name].result(timeout=30)
    yield name
    client.delete_topics([name])[name].result(timeout=30)


def clickhouse() -> ClickHouseHttp:
    return ClickHouseHttp(
        CLICKHOUSE, os.environ.get("CLICKHOUSE_USER", "pmrt"), os.environ["CLICKHOUSE_PASSWORD"]
    )


def book(asset: str, market: str, ts: int, seq: int, bid: str, ask: str) -> dict[str, Any]:
    return {
        "event_type": "book",
        "market": market,
        "asset_id": asset,
        "timestamp": str(ts),
        "epoch": "e1",
        "seq": seq,
        "bids": [{"price": bid, "size": "100"}],
        "asks": [{"price": ask, "size": "80"}],
    }


def change(market: str, asset: str, ts: int, seq: int, price: str, size: str, bid: str, ask: str) -> bytes:
    entry = {"asset_id": asset, "price": price, "size": size, "side": "BUY", "best_bid": bid, "best_ask": ask}
    return orjson.dumps(
        {
            "event_type": "price_change",
            "market": market,
            "timestamp": str(ts),
            "price_changes": [entry | {"epoch": "e1", "seq": seq}],
        }
    )


def write_raw(topic: str, t0: int, ids: dict[str, str]) -> int:
    """A morning of two markets on two connections, as capture would have written it."""
    from confluent_kafka import Producer

    producer = Producer(client_config(BROKERS, **{"acks": "all", "enable.idempotence": True}))
    m1, m2, a1, a2, b1 = (ids[k] for k in ("m1", "m2", "a1", "a2", "b1"))
    frames = {
        "c0": [
            orjson.dumps([book(a1, m1, t0, 10, "0.40", "0.42"), book(a2, m1, t0, 10, "0.58", "0.60")]),
            change(m1, a1, t0 + 20_000, 11, "0.41", "7", "0.41", "0.42"),
            change(m1, a1, t0 + 70_000, 12, "0.41", "0", "0.40", "0.42"),
            orjson.dumps(
                {
                    "event_type": "last_trade_price",
                    "market": m1,
                    "asset_id": a1,
                    "price": "0.42",
                    "size": "5",
                    "side": "BUY",
                    "timestamp": str(t0 + 71_000),
                    "transaction_hash": "0x" + m1,
                }
            ),
            orjson.dumps(
                {
                    "event_type": "new_market",
                    "id": m2,
                    "market": m2,
                    "question": "Will the test pass?",
                    "assets_ids": [b1],
                    "outcomes": ["Yes"],
                    "timestamp": str(t0 + 72_000),
                }
            ),
            b"{this frame is cut off",
        ],
        "c1": [
            orjson.dumps([book(b1, m2, t0 + 1_000, 3, "0.10", "0.20")]),
            change(m2, b1, t0 + 130_000, 4, "0.12", "9", "0.12", "0.20"),
        ],
    }
    count = 0
    for conn, payloads in frames.items():
        session = Session(conn)
        records = [session.control("connected"), session.control("subscribed", tokens=2)]
        records += [
            session.data(p, recv_ns=(t0 + 2_000 + i * 30_000) * 1_000_000) for i, p in enumerate(payloads)
        ]
        for record in records:
            producer.produce(topic, key=conn.encode(), value=record.payload, headers=record.headers())
            count += 1
    # Capture's listing names m1's two tokens (see pmrt.capture.listing).
    market = {
        "id": "1",
        "condition_id": m1,
        "question": "Will the pipeline name it?",
        "slug": "will-the-pipeline-name-it",
        "event": "Integration test",
        "group": None,
        "category": "will",
        "tokens": [a1, a2],
        "outcomes": ["Yes", "No"],
        "end": "2026-12-31T00:00:00Z",
    }
    record = Session("listing").control("markets", markets=[market])
    producer.produce(topic, key=b"listing", value=record.payload, headers=record.headers())
    count += 1
    assert producer.flush(30) == 0
    return count


class Recording(Normalizer):
    """The normalizer, also keeping the distinct rows it published per table."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.distinct: dict[str, set[Any]] = {}
        self.expected = Expected()

    def _publish(self, kind: str, row: dict[str, Any]) -> None:
        table = TABLE_FOR_TOPIC[TOPICS[kind]]
        self.distinct.setdefault(table, set()).add(IDENTITY.get(table, lambda r: r["id"])(row))
        self.expected(kind, row)
        super()._publish(kind, row)


def normalize(topic: str, expected: int) -> Recording:
    from confluent_kafka import Consumer, Producer

    group = f"test-normalizer-{uuid.uuid4().hex[:8]}"
    consumer = Consumer(client_config(BROKERS, **{"group.id": group, "enable.auto.commit": False}))
    producer = Producer(client_config(BROKERS, **{"acks": "all", "enable.idempotence": True}))
    normalizer = Recording(consumer, producer, raw_topic=topic)
    deadline = time.monotonic() + 60
    normalizer.run(lambda: normalizer.records >= expected or time.monotonic() > deadline)
    consumer.close()
    assert normalizer.records == expected
    return normalizer


def load(ch: ClickHouseHttp) -> Loader:
    """One sink pass over the derived topics from the start, with a new consumer group."""
    from confluent_kafka import Consumer

    consumer = Consumer(
        client_config(
            BROKERS,
            **{
                "group.id": f"test-sink-{uuid.uuid4().hex[:8]}",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            },
        )
    )
    consumer.subscribe(list(TOPICS.values()))
    dead: list[bytes] = []
    loader = Loader(ch, lambda table, row, error: dead.append(row))
    last: list[float | None] = [None]
    deadline = time.monotonic() + 90

    def done() -> bool:  # 8 s after the last batch, once there has been one
        now = time.monotonic()
        return (last[0] is not None and now - last[0] > 8) or now > deadline

    run(consumer, loader, done, max_wait_s=0.5, on_batch=lambda stats: last.__setitem__(0, time.monotonic()))
    consumer.close()
    assert dead == []
    return loader


def stored(ch: ClickHouseHttp, table: str, ids: dict[str, str]) -> tuple[int, int]:
    """(rows, rows after FINAL) of this test's markets or tokens."""
    if table in ("pm.lifecycle", "pm.gaps"):
        where = f"market IN ('{ids['m1']}', '{ids['m2']}')"
    else:
        where = f"asset_id IN ('{ids['a1']}', '{ids['a2']}', '{ids['b1']}')"
    raw = int(ch.query(f"SELECT count() FROM {table} WHERE {where}"))  # noqa: S608 (test ids)
    final = int(ch.query(f"SELECT count() FROM {table} FINAL WHERE {where}"))  # noqa: S608
    return raw, final


def test_every_derived_row_is_stored_once_even_when_redelivered(raw_topic):
    ch = clickhouse()
    assert apply_schema(ch) == 8
    apply_schema(ch)  # idempotent

    tag = uuid.uuid4().hex[:8]
    ids = {k: f"{k}-{tag}" for k in ("m1", "m2", "a1", "a2", "b1")}
    boundary = (int(time.time() * 1000) // QUARTER - 1) * QUARTER  # the quarter-hour before the last one
    t0 = boundary - MIN  # so the events cross it
    expected = write_raw(raw_topic, t0, ids)

    normalizer = normalize(raw_topic, expected)
    published = normalizer.distinct
    assert normalizer.dead_letters == 1
    assert {"pm.tob", "pm.trades", "pm.depth_1m", "pm.books_15m", "pm.lifecycle", "pm.outcomes"} <= set(
        published
    )
    assert len(published["pm.books_15m"]) == 3  # every token's book at the boundary

    load(ch)
    for table, rows in published.items():
        raw, final = stored(ch, table, ids)
        assert final == len(rows), table  # every distinct row is there, once

    load(ch)  # the same messages again, as after a crash before a commit
    for table, rows in published.items():
        raw, final = stored(ch, table, ids)
        assert final == len(rows), table
        assert raw >= final

    a1_minute0 = ch.query(
        "SELECT bid, bid_size, ask FROM pm.depth_1m FINAL "  # noqa: S608 (test ids)
        f"WHERE asset_id = '{ids['a1']}' AND minute = {t0} FORMAT TSV"
    ).split()
    assert a1_minute0 == ["410000", "7", "420000"]  # the book at the end of the first minute
    a1_book = ch.query(
        "SELECT bids, asks FROM pm.books_15m FINAL "  # noqa: S608 (test ids)
        f"WHERE asset_id = '{ids['a1']}' AND at = {boundary} FORMAT TSV"
    ).strip()
    assert a1_book == "[(410000,7),(400000,100)]\t[(420000,80)]"  # the book at the boundary

    # The store check's fingerprints agree with ClickHouse's own (MD5 on both sides).
    tokens = f"asset_id IN ('{ids['a1']}', '{ids['a2']}', '{ids['b1']}')"
    markets = f"market IN ('{ids['m1']}', '{ids['m2']}')"
    where = {table: markets if table in ("pm.lifecycle", "pm.gaps") else tokens for table in IDENTITY_SQL}
    result = compare(normalizer.expected.tables(), stored_fingerprints(ch, where))
    assert result["ok"], result
    lifecycle = ch.query(
        f"SELECT question, assets_ids FROM pm.lifecycle FINAL WHERE market = '{ids['m2']}' FORMAT TSV"  # noqa: S608
    ).strip()
    assert lifecycle == f"Will the test pass?\t['{ids['b1']}']"
    names = ch.query(
        "SELECT outcome, question, market FROM pm.outcomes FINAL "  # noqa: S608 (test ids)
        f"WHERE asset_id IN ('{ids['a1']}', '{ids['a2']}') ORDER BY outcome_index FORMAT TSV"
    ).strip()
    assert (
        names == f"Yes\tWill the pipeline name it?\t{ids['m1']}\nNo\tWill the pipeline name it?\t{ids['m1']}"
    )

    assert dead_lettered(raw_topic) == [b"{this frame is cut off"]


def dead_lettered(raw_topic: str) -> list[bytes]:
    from confluent_kafka import Consumer

    consumer = Consumer(
        client_config(
            BROKERS,
            **{"group.id": f"test-dlq-{uuid.uuid4().hex[:8]}", "auto.offset.reset": "earliest"},
        )
    )
    consumer.subscribe([DLQ_TOPIC])
    found: list[bytes] = []
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline and not found:
        for msg in consumer.consume(num_messages=500, timeout=1):
            if msg.error():
                continue
            headers = dict(msg.headers() or [])
            if headers.get("raw", b"").decode().startswith(f"{raw_topic}/"):
                found.append(msg.value())
    consumer.close()
    return found

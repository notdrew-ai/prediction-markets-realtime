"""Raw records to ClickHouse rows, through a real Redpanda and a real ClickHouse.

Skipped unless KAFKA_BROKERS and CLICKHOUSE_URL are set (CI starts both with compose).
The test writes raw records the way capture does into a fresh topic, runs the
normalizer and the sink in-process, and checks that every distinct derived row is
stored once, that a full redelivery changes nothing, and that an unreadable frame
lands on the dead-letter topic. Its events cross an hour, so every table gets rows. Its
markets and tokens are random, so reruns against the same
database don't see each other.
"""

from __future__ import annotations

import os
import re
import shutil
import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import orjson
import pytest

from pmrt import analysis, hostreport, lanes, prices, soccer, verify_live
from pmrt.capture.frames import Session
from pmrt.capture.sinks import KafkaSink
from pmrt.kafka import DERIVED_CONFIG, client_config, ensure_topics
from pmrt.normalize import checkpoint, derived
from pmrt.normalize.book import Book
from pmrt.normalize.derived import TOPICS
from pmrt.normalize.service import Normalizer
from pmrt.sink.clickhouse import (
    DLQ_TOPIC,
    TABLE_FOR_TOPIC,
    ClickHouseHttp,
    Loader,
    apply_schema,
    run,
    schema_statements,
)
from pmrt.verify_store import IDENTITY_SQL, Expected, compare
from pmrt.verify_store import stored as stored_fingerprints

from .test_redpanda import BROKERS, admin

CLICKHOUSE = os.environ.get("CLICKHOUSE_URL")
pytestmark = pytest.mark.skipif(
    not (BROKERS and CLICKHOUSE), reason="needs a broker and ClickHouse: set KAFKA_BROKERS and CLICKHOUSE_URL"
)
TEST_LANE = 7  # the pipeline test's coverage rows, apart from the other tests'
MIN = 60_000
HOUR = 60 * MIN
# What makes a row the same row in each table (its sorting key; the id is made of it).
IDENTITY = {
    "pm.tob": lambda r: (r["asset_id"], r["ts"], r["epoch"] or "", r["seq"] or 0),
    "pm.depth_1m": lambda r: (r["asset_id"], r["minute"]),
    "pm.books_15m": lambda r: (r["asset_id"], r["at"]),
    "pm.liquidity_1h": lambda r: (r["asset_id"], r["at"]),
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
    # Capture's listing names m1's two tokens and says what it last traded at (pmrt.capture.listing).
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
        "last_trade_price": 0.4,
    }
    sink = KafkaSink(producer, topic)
    sink.send(Session("listing").control("markets", markets=[market]))
    for conn, payloads in frames.items():
        session = Session(conn)
        records = [session.control("connected"), session.control("subscribed", tokens=2)]
        records += [
            session.data(p, recv_ns=(t0 + 2_000 + i * 30_000) * 1_000_000) for i, p in enumerate(payloads)
        ]
        for n, record in enumerate(records):
            sink.send(record)
            if n % 3 == 2:  # rounds of three records, across connections
                sink.end_round()
    assert sink.flush(30) == 0
    return sink.stats()["delivered"]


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
    normalizer = Recording(consumer, producer, raw_topic=topic, lane=TEST_LANE)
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
    elif table == "pm.coverage_1m":
        where = f"lane = {TEST_LANE}"
    else:
        where = f"asset_id IN ('{ids['a1']}', '{ids['a2']}', '{ids['b1']}')"
    raw = int(ch.query(f"SELECT count() FROM {table} WHERE {where}"))  # noqa: S608 (test ids)
    final = int(ch.query(f"SELECT count() FROM {table} FINAL WHERE {where}"))  # noqa: S608
    return raw, final


def test_every_derived_row_is_stored_once_even_when_redelivered(raw_topic):
    ch = clickhouse()
    assert apply_schema(ch) == len(schema_statements())
    apply_schema(ch)  # idempotent

    tag = uuid.uuid4().hex[:8]
    ids = {k: f"{k}-{tag}" for k in ("m1", "m2", "a1", "a2", "b1")}
    boundary = (int(time.time() * 1000) // HOUR - 1) * HOUR  # the hour before the last one
    t0 = boundary - MIN  # so the events cross it
    expected = write_raw(raw_topic, t0, ids)

    normalizer = normalize(raw_topic, expected)
    published = normalizer.distinct
    assert normalizer.dead_letters == 1
    assert {"pm.tob", "pm.trades", "pm.depth_1m", "pm.books_15m", "pm.lifecycle", "pm.outcomes"} <= set(
        published
    )
    assert len(published["pm.books_15m"]) == 3  # every token's book at the boundary
    assert len(published["pm.liquidity_1h"]) == 3  # and its liquidity, as it's on the hour
    assert len(published["pm.coverage_1m"]) == 3  # frames came in over three minutes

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

    a1_hour = ch.query(
        "SELECT synced, mid, spread, bid_depth_5c, last_trade, last_trade_ts, trades, volume "  # noqa: S608
        f"FROM pm.liquidity_1h FINAL WHERE asset_id = '{ids['a1']}' AND at = {boundary} FORMAT TSV"
    ).split()
    # Its one trade came after the hour, so the last price is the listing's
    assert a1_hour == ["true", "415000", "10000", "107", "400000", "\\N", "0", "0"]

    # The store check's fingerprints agree with ClickHouse's own (MD5 on both sides).
    tokens = f"asset_id IN ('{ids['a1']}', '{ids['a2']}', '{ids['b1']}')"
    markets = f"market IN ('{ids['m1']}', '{ids['m2']}')"
    where = {table: markets if table in ("pm.lifecycle", "pm.gaps") else tokens for table in IDENTITY_SQL}
    where["pm.coverage_1m"] = f"lane = {TEST_LANE}"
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


def test_the_daily_check_finds_a_row_that_is_gone(raw_topic, tmp_path):
    """A normalizer that stops and starts again, a window from its older checkpoint, and then a row
    less in ClickHouse."""
    from confluent_kafka import Consumer, Producer

    ch = clickhouse()
    apply_schema(ch)
    tag = uuid.uuid4().hex[:8]
    # 35 minutes around the top of an hour some days ago, which the other tests leave alone
    top = (int(time.time() * 1000) // HOUR - 80 - int(tag, 16) % 60) * HOUR
    start = top - 5 * MIN
    ids = {k: f"{k}-{tag}" for k in ("m1", "m2", "a1", "a2", "b1")}
    group, path = f"test-normalizer-{tag}", tmp_path / "0" / "normalizer.ckpt.json.gz"
    written = 0

    def write(*frames: tuple[int, bytes]) -> None:
        """Frames received at these times, on a connection that opens first and closes last."""
        nonlocal written
        now = [frames[0][0] - 1_000]
        session = Session("c0", clock_ns=lambda: now[0] * 1_000_000)
        sink = KafkaSink(Producer(client_config(BROKERS, **{"acks": "all"})), raw_topic)
        names = Session("listing", clock_ns=lambda: now[0] * 1_000_000)
        market = {"id": "1", "condition_id": ids["m1"], "question": "?", "tokens": [ids["a1"], ids["a2"]]}
        sink.send(names.control("markets", markets=[market]))
        sink.send(session.control("connected"))
        sink.send(session.control("subscribed", assets=list(ids.values())[2:]))
        for ts, payload in frames:
            sink.send(session.data(payload, recv_ns=ts * 1_000_000))
        now[0] = frames[-1][0]
        sink.send(session.control("closed", reason="1001", last_recv_ns=now[0] * 1_000_000))
        assert sink.flush(30) == 0
        written += sink.stats()["delivered"]

    def normalize() -> None:
        consumer = Consumer(client_config(BROKERS, **{"group.id": group, "enable.auto.commit": False}))
        producer = Producer(client_config(BROKERS, **{"acks": "all", "enable.idempotence": True}))
        normalizer = Normalizer(consumer, producer, raw_topic=raw_topic, checkpoint_path=path)
        before = done[0]
        deadline = time.monotonic() + 60
        normalizer.run(lambda: before + normalizer.records >= written or time.monotonic() > deadline)
        consumer.close()
        done[0] += normalizer.records
        assert done[0] == written

    done = [0]
    books = [
        book(ids["a1"], ids["m1"], start, 1, "0.40", "0.42"),
        book(ids["b1"], ids["m2"], start, 1, "0.1", "0.2"),
    ]
    write((start - 30 * MIN, orjson.dumps(books)))
    normalize()
    older = tmp_path / "kept" / "0" / path.name  # apart: the normalizer drops the ones over 6 hours old
    older.parent.mkdir(parents=True)
    shutil.copy(path, older)
    checkpoint.keep(older, start / 1000 - 600)
    trade = {"event_type": "last_trade_price", "market": ids["m1"], "asset_id": ids["a1"], "side": "BUY"}
    write(
        (start + MIN, orjson.dumps(books)),  # reconnected: a gap ends in the window
        *(
            (at, change(ids["m1"], ids["a1"], at, 2 + n, f"0.{30 + n}", "7", "0.40", "0.42"))
            for n in range(8)
            for at in [start + (2 + 4 * n) * MIN]
        ),
        (start + 34 * MIN, change(ids["m1"], ids["a1"], start + 34 * MIN, 10, "0.41", "7", "0.41", "0.42")),
        (top + MIN, orjson.dumps(trade | {"price": "0.42", "size": "5", "timestamp": str(top + MIN)})),
        (start + 60 * MIN, change(ids["m1"], ids["a1"], start + 60 * MIN, 11, "0.41", "1", "0.41", "0.42")),
    )
    normalize()
    load(ch)

    def look() -> dict[str, Any]:
        kept = tmp_path / "kept"
        return verify_live.check(BROKERS, ch, start // 1000, checkpoints=kept, topics=[raw_topic])

    found = look()
    assert found["ok"], found
    seen = {table.removeprefix("pm."): rows["implied"] for table, rows in found["tables"].items()}
    assert all(seen[table] for table in ("tob", "trades", "depth_1m", "books_15m", "liquidity_1h")), seen
    assert (seen["gaps"], seen["outcomes"]) == (1, 2)
    ch.query(f"DELETE FROM pm.depth_1m WHERE asset_id = '{ids['a1']}' AND minute = {start + 6 * MIN}")  # noqa: S608
    found = look()
    assert not found["ok"]
    assert [table for table, rows in found["tables"].items() if not rows["same"]] == ["pm.depth_1m"]
    assert found["tables"]["pm.depth_1m"]["implied"] == found["tables"]["pm.depth_1m"]["stored"] + 1
    ch.query(f"DELETE FROM pm.outcomes WHERE asset_id = '{ids['a2']}'")  # noqa: S608 (a test id)
    assert look()["tables"]["pm.outcomes"] == {"implied": 2, "stored": 1, "same": False}


def test_topics_are_created_and_changed_on_a_running_broker():
    """A deploy that adds a derived topic, or changes how long they're kept, doesn't restart
    the broker."""
    from confluent_kafka.admin import ConfigResource, NewTopic, ResourceType

    new, old = (f"test.derived.{uuid.uuid4().hex[:8]}" for _ in range(2))
    client = admin()
    day = NewTopic(old, num_partitions=4, replication_factor=1, config={"retention.ms": "86400000"})
    client.create_topics([day])[old].result(timeout=30)
    assert ensure_topics(BROKERS, [*TOPICS.values(), old, new]) == [new, old]
    assert ensure_topics(BROKERS, [*TOPICS.values(), old, new]) == []
    for topic in (new, old):
        assert len(client.list_topics(timeout=30).topics[topic].partitions) == 4
        resource = ConfigResource(ResourceType.TOPIC, topic)
        config = client.describe_configs([resource])[resource].result(timeout=30)
        assert config["retention.ms"].value == DERIVED_CONFIG["retention.ms"]
        client.delete_topics([topic])[topic].result(timeout=30)


def test_a_resolved_markets_books_from_before_its_end_are_kept_and_come_back_in_one_query():
    """Everything the thin-books analysis needs, without the tables that expire: books_15m's
    rows are deleted here before the query, as its TTL would in 14 days."""
    ch = clickhouse()
    apply_schema(ch)
    # An hourly copy from before pm.books_to_keep, as on the server, gets the new query
    ch.query("ALTER TABLE pm.keep_books_before_end MODIFY QUERY SELECT * FROM pm.books_before_end WHERE 0")
    apply_schema(ch)
    copy = " ".join(ch.query("SHOW CREATE TABLE pm.keep_books_before_end FORMAT TSVRaw").split())
    assert copy.endswith("AS SELECT * FROM pm.books_to_keep SETTINGS max_threads = 1"), copy
    tag = uuid.uuid4().hex[:8]
    market, yes, no = f"m-{tag}", f"yes-{tag}", f"no-{tag}"
    end = (int(time.time() * 1000) // HOUR - 2) * HOUR + 45 * MIN  # a market that ended at a quarter to
    horizons = (24, 72, 144, 168)  # hours before the end
    info = {"condition_id": market, "id": "1", "question": "Will X win?", "category": "epl"}
    outcomes = [
        derived.outcome(asset, i, name, info, 1) | {"end_ts": end}
        for i, (asset, name) in enumerate(((yes, "Yes"), (no, "No")))
    ]
    books, liquidity = [], []
    for at in (end - hours * HOUR for hours in horizons):
        for asset, bid, ask, last in ((yes, "0.45", "0.49", 440_000), (no, "0.40", "0.60", 560_000)):
            b = Book(asset)
            b.load([{"price": bid, "size": "10"}], [{"price": ask, "size": "20"}])
            b.epoch = "e"
            books.append(derived.book_15m(market, b, at))
            hour = at // HOUR * HOUR
            traded = {"last_trade": last, "last_trade_ts": hour - 5 * MIN}
            seen = {"synced": True, **traded, "trades": 3, "shares": 30.0, "usd": 13.2}
            liquidity.append(derived.liquidity_1h(market, b, hour, **seen))
    event = {"market": market, "winning_asset_id": no, "winning_outcome": "No"}
    for table, rows in {
        "pm.outcomes": outcomes,
        "pm.books_15m": books,
        "pm.liquidity_1h": liquidity,
        "pm.lifecycle": [derived.lifecycle("market_resolved", event, end + HOUR)],
    }.items():
        ch.insert(table, [orjson.dumps(row) for row in rows])

    def keep() -> int:
        ch.query("SYSTEM REFRESH VIEW pm.keep_books_before_end")
        ch.query("SYSTEM WAIT VIEW pm.keep_books_before_end")  # fails if the refresh failed
        return int(ch.query(f"SELECT count() FROM pm.books_before_end WHERE market = '{market}'"))  # noqa: S608

    assert keep() == 8  # two outcomes, four times
    assert keep() == 8  # a book kept once isn't copied again
    ch.query(f"DELETE FROM pm.books_15m WHERE market = '{market}'")  # noqa: S608 (a test id)
    text = ch.query(
        "SELECT outcome, hours_before, won, shown, mid, spread, bid_depth_5c, ask_depth_5c, last_trade, "  # noqa: S608
        "dateDiff('minute', last_trade_time, book_time) AS trade_age, "
        "dateDiff('minute', book_time, ends) AS age, dateDiff('minute', levels_time, ends) AS levels_age, "
        f"bids FROM pm.resolved_markets WHERE market = '{market}' ORDER BY outcome, hours_before FORMAT TSV"
    )
    # Yes had a 4-cent spread, so its midpoint is shown; No's 20 cents show the last trade.
    # The hourly row is from the hour before (the market ended at a quarter to), the levels
    # from the exact quarter-hour.
    seen = {
        "No": "true\t560000\t500000\t200000\t0\t0\t560000\t5\t{hourly}\t{levels}\t[(400000,10)]",
        "Yes": "false\t470000\t470000\t40000\t10\t20\t440000\t5\t{hourly}\t{levels}\t[(450000,10)]",
    }
    assert text.splitlines() == [
        f"{name}\t{hours}\t" + row.format(hourly=hours * 60 + 45, levels=hours * 60)
        for name, row in seen.items()
        for hours in horizons
    ]
    plan = ch.query("EXPLAIN SELECT * FROM pm.resolved_markets")
    assert not {"pm.tob", "pm.depth_1m", "pm.books_15m"} & set(re.findall(r"pm\.\w+", plan)), plan


def test_what_a_market_paid_is_what_the_listing_says_and_until_then_what_was_announced():
    ch = clickhouse()
    # A table from before `payouts` gets the column, as on the server
    ch.query("CREATE DATABASE IF NOT EXISTS pm")
    apply_schema(ch)
    ch.query("ALTER TABLE pm.lifecycle DROP COLUMN payouts")
    tag = uuid.uuid4().hex[:8]
    end = int(time.time() * 1000) - 5 * HOUR
    results = {  # who won as announced, and what was paid as listed
        "announced": ("yes", None),
        "missed": (None, ["0", "1"]),
        "both": ("yes", ["1", "0"]),
        "called-off": ("yes", ["0.69", "0.31"]),  # names a winner, and there wasn't one
    }
    outcomes, events, closed = [], [], []
    for name, (announced, paid) in results.items():
        market, tokens = f"{name}-{tag}", [f"{name}-{side}-{tag}" for side in ("yes", "no")]
        info = {"condition_id": market, "id": "1", "question": "Will X win?", "category": "epl"}
        outcomes += [
            derived.outcome(t, i, side, info, 1) | {"end_ts": end}
            for i, (t, side) in enumerate(zip(tokens, ("Yes", "No"), strict=True))
        ]
        if announced:
            event = {"market": market, "winning_asset_id": tokens[0], "winning_outcome": "Yes"}
            events.append(derived.lifecycle("market_resolved", event, end + HOUR))
        if paid:
            listed = {"condition_id": market, "tokens": tokens, "outcomes": ["Yes", "No"], "paid": paid}
            closed.append(derived.market_closed(listed | {"closed": "2026-12-24 17:10:26.737346+00"}))
    ch.columns = {}
    ch.load_columns()
    ch.insert("pm.lifecycle", [orjson.dumps(row) for row in events])  # stored before the column existed
    apply_schema(ch)
    ch.insert("pm.outcomes", [orjson.dumps(row) for row in outcomes])
    ch.insert("pm.lifecycle", [orjson.dumps(row) for row in closed * 2])  # written twice, stored once
    text = ch.query(
        "SELECT splitByString('-yes-', splitByString('-no-', asset_id)[1])[1] AS name, outcome, won, payout "  # noqa: S608
        f"FROM pm.resolved_markets WHERE market LIKE '%-{tag}' AND hours_before = 24 "
        "ORDER BY name, outcome FORMAT TSV"
    )
    assert text.splitlines() == [
        "announced\tNo\tfalse\t0",
        "announced\tYes\ttrue\t1000000",
        "both\tNo\tfalse\t0",
        "both\tYes\ttrue\t1000000",
        "called-off\tNo\t\\N\t310000",
        "called-off\tYes\t\\N\t690000",
        "missed\tNo\ttrue\t1000000",
        "missed\tYes\tfalse\t0",
    ]


def test_the_one_query_has_the_price_of_the_first_project_and_what_the_market_is():
    """An empty side counts as 0 or $1, with both empty it keeps its last price, and no book is no
    price: it mustn't look like 50%."""
    ch = clickhouse()
    apply_schema(ch)
    # Tables from before these columns get them, as on the server
    for table, column in (
        ("lifecycle", "volume_usd"),
        ("outcomes", "kind"),
        ("outcomes", "start_ts"),
    ):
        ch.query(f"ALTER TABLE pm.{table} DROP COLUMN {column}")
    ch.query("DROP VIEW pm.resolved_markets")
    for column in ("history_price", "full_spread"):
        ch.query(f"ALTER TABLE pm.liquidity_1h DROP COLUMN {column}")
    apply_schema(ch)

    tag = uuid.uuid4().hex[:8]
    end = (int(time.time() * 1000) // HOUR - 5) * HOUR
    books = {  # hours before kickoff -> best bid and ask of the first outcome
        168: ("0.40", "0.45"),
        144: (None, "0.97"),  # nobody bids
        72: ("0.02", None),  # nobody sells
        24: (None, None),  # nobody does either
    }
    slug = f"epl-ars-che-{tag}-2026-12-30-total-2pt5"
    info = {
        "condition_id": f"m-{tag}",
        "id": "1",
        "question": "Arsenal vs. Chelsea: O/U 2.5",
        "slug": slug,
        "category": "epl",
        "kind": "totals",
        "start": datetime.fromtimestamp((end - 150 * HOUR) / 1000, UTC).isoformat(),
    }
    tokens = [f"over-{tag}", f"under-{tag}"]
    rows = []
    for hours, (bid, ask) in books.items():
        b = Book(tokens[0])
        b.load(
            [{"price": bid, "size": "10"}] if bid else [],
            [{"price": ask, "size": "20"}] if ask else [],
        )
        quiet = {"last_trade": None, "last_trade_ts": None, "trades": 0, "shares": 0.0, "usd": 0.0}
        rows.append(derived.liquidity_1h(f"m-{tag}", b, end - hours * HOUR, synced=True, **quiet))
    closed = {
        "condition_id": info["condition_id"],
        "tokens": tokens,
        "outcomes": ["Over", "Under"],
        "paid": ["0", "1"],
        "closed": "2026-12-30 17:10:26.737346+00",
        "volume": 1234.5,
    }
    ch.insert(
        "pm.outcomes",
        [
            orjson.dumps(derived.outcome(t, i, name, info, 1) | {"end_ts": end})
            for i, (t, name) in enumerate(zip(tokens, closed["outcomes"], strict=True))
        ],
    )
    ch.insert("pm.liquidity_1h", [orjson.dumps(row) for row in rows])
    ch.insert("pm.lifecycle", [orjson.dumps(derived.market_closed(closed))])
    text = ch.query(
        "SELECT outcome_index, hours_before, history_price, full_spread, mid, hours_listed, won "  # noqa: S608
        f"FROM pm.resolved_markets WHERE market = 'm-{tag}' "
        "ORDER BY outcome_index, hours_before DESC FORMAT TSV"
    )
    none = "\\N"
    assert text.splitlines() == [
        "0\t168\t425000\t50000\t425000\t-18\tfalse",
        f"0\t144\t485000\t970000\t{none}\t6\tfalse",
        f"0\t72\t510000\t980000\t{none}\t78\tfalse",
        f"0\t24\t510000\t1000000\t{none}\t126\tfalse",
        *(f"1\t{hours}\t{none}\t{none}\t{none}\t{none}\ttrue" for hours in books),
    ]
    what = ch.query(
        "SELECT DISTINCT match, kind, market_volume_usd "  # noqa: S608 (a test id)
        f"FROM pm.resolved_markets WHERE market = 'm-{tag}' FORMAT TSV"
    )
    assert what.splitlines() == [f"epl-ars-che-{tag}-2026-12-30\ttotals\t1234.5"]


def test_the_analysis_finds_its_sample_and_nothing_else():
    """Soccer's four kinds and its match winners. Football calls its totals the same, and cricket has
    matches that end in a draw."""
    ch = clickhouse()
    apply_schema(ch)
    tag = uuid.uuid4().hex[:8]
    first, last = (int(when.timestamp() * 1000) for when in (analysis.FIRST, analysis.LAST))
    kickoff = first + 3 * 24 * HOUR
    waiting = analysis.undecided(ch)
    empty, close = (None, "0.97"), ("0.44", "0.48")
    quiet = {"last_trade": None, "last_trade_ts": None, "trades": 0, "shares": 0.0, "usd": 0.0}
    rows = {table: [] for table in ("pm.outcomes", "pm.liquidity_1h", "pm.lifecycle")}
    for name, kind, question, end, paid, books in (
        ("over", "totals", "A vs. B: O/U 2.5", kickoff, ["1", "0"], {144: empty, 72: close}),
        ("win", "moneyline", "Will A win on 2027-01-09?", kickoff, ["0", "1"], {144: close}),
        ("draw", "moneyline", "Will A vs. B end in a draw?", kickoff, ["0", "1"], {144: close}),
        ("score", "soccer_exact_score", "A 1 - 0 B?", kickoff, ["0", "1"], {144: close}),
        ("early", "totals", "?", first - 1, ["0", "1"], {144: close}),
        ("late", "totals", "?", last, ["0", "1"], {144: close}),
        ("off", "totals", "?", kickoff, ["0.5", "0.5"], {144: close}),  # called off: nobody won
        ("unlisted", "spreads", "?", kickoff, ["0", "1"], {}),
        ("open", "spreads", "?", kickoff, None, {144: close}),
        ("nfl-over", "totals", "C vs. D: O/U 44.5", kickoff, ["1", "0"], {144: close}),
        ("nfl-open", "spreads", "?", kickoff, None, {144: close}),
        (f"cr{tag}-win", "moneyline", "Will E win on 2027-01-09?", kickoff, ["1", "0"], {144: close}),
        (f"cr{tag}-draw", "moneyline", "Will E vs. F end in a draw?", kickoff, ["0", "1"], {144: close}),
        (f"cr{tag}-total", "totals", "E vs. F: O/U 300.5", kickoff, ["1", "0"], {144: close}),
        (f"cr{tag}-toss", "cricket_toss_winner", "?", kickoff, ["1", "0"], {}),
    ):
        market, tokens = f"{name}-{tag}", [f"{name}-{side}-{tag}" for side in (0, 1)]
        league = name.split("-")[0] if "-" in name else "epl"
        slug = f"{league}-aaa-bbb-{tag}-2027-01-09-{name}"
        info = {"condition_id": market, "id": "1", "question": question, "slug": slug, "kind": kind}
        info["category"] = league
        for index, token in enumerate(tokens):
            row = derived.outcome(token, index, "Yes" if index == 0 else "No", info, 1)
            rows["pm.outcomes"].append(row | {"end_ts": end})
            for hours, (bid, ask) in books.items():
                book = Book(token)
                book.load(*([{"price": p, "size": "5"}] if p else [] for p in (bid, ask)))
                at = (end - hours * HOUR) // HOUR * HOUR
                rows["pm.liquidity_1h"].append(derived.liquidity_1h(market, book, at, synced=True, **quiet))
        if paid:
            closed = {"condition_id": market, "tokens": tokens, "outcomes": ["Yes", "No"], "paid": paid}
            closed |= {"closed": "2027-01-09 17:10:26+00", "volume": 1234.5}
            rows["pm.lifecycle"].append(derived.market_closed(closed))
    for table, found in rows.items():
        ch.insert(table, [orjson.dumps(row) for row in found])

    match = f"epl-aaa-bbb-{tag}-2027-01-09"
    sample = [market for market in analysis.markets(ch) if market.match == match]
    near = analysis.Book(460_000, 40_000, True)
    assert sorted(sample, key=lambda market: market.kind) == [
        analysis.Market("match winners", match, 1234.5, False, {144: near}, "epl"),
        analysis.Market(
            "totals", match, 1234.5, True, {144: analysis.Book(485_000, 970_000, False), 72: near}, "epl"
        ),
    ]
    assert not [market for market in analysis.markets(ch) if tag in market.match and market.match != match]
    assert analysis.undecided(ch) == waiting + 1


def test_the_checks_against_polymarket_find_their_rows():
    """What ``pmrt.soccer`` and ``pmrt.prices`` ask the store: first outcomes of soccer's markets."""
    ch = clickhouse()
    apply_schema(ch)
    tag = uuid.uuid4().hex[:8]
    mark = (int(time.time() * 1000) // (12 * HOUR) - 5) * 12 * HOUR
    quiet = {"last_trade": None, "last_trade_ts": None, "trades": 0, "shares": 0.0, "usd": 0.0}
    rows = {table: [] for table in ("pm.outcomes", "pm.liquidity_1h", "pm.books_15m", "pm.tob")}
    now = datetime.now(UTC)
    for name, kind, first, live in (
        ("over", "totals", "Over", True),
        ("yes", "moneyline", "Yes", True),  # a match winner
        ("draw", "moneyline", "Yes", True),
        ("lakers", "moneyline", "Lakers", True),  # basketball's
        ("points", "totals", "Over", True),
        ("down", "spreads", "Arsenal", False),  # its connection was down
        ("other", None, "Yes", True),
    ):
        market = f"{name}-{tag}"
        league = "nba" if name in ("lakers", "points") else "epl"
        info = {"condition_id": market, "id": "1", "category": league, "kind": kind}
        info["question"] = "Will A vs. B end in a draw?" if name == "draw" else "?"
        info["slug"] = f"{league}-{tag}-2027-01-09-{name}"
        info["end"] = (now + timedelta(days=7 if name == "yes" else 1)).strftime("%Y-%m-%dT%H:%M:%SZ")
        for index, outcome in enumerate((first, "the other")):
            asset = f"{name}-{index}-{tag}"
            book = Book(asset)
            book.epoch, book.seq = "e", 1
            book.load([], [{"price": "0.97", "size": "5"}])
            rows["pm.outcomes"].append(derived.outcome(asset, index, outcome, info, 1))
            rows["pm.liquidity_1h"].append(derived.liquidity_1h(market, book, mark, synced=live, **quiet))
            rows["pm.books_15m"].append(derived.book_15m(market, book, mark))
            for minutes, bid in ((-30, "0.01"), (-20, "0.02"), (1, "0.03"), (2, "0.50"), (11, "0.60")):
                book.seq += 1
                book.load([{"price": bid, "size": "5"}], [{"price": "0.97", "size": "5"}])
                rows["pm.tob"].append(derived.tob(market, book, mark + minutes * MIN))
    for table, found in rows.items():
        ch.insert(table, [orjson.dumps(row) for row in found])

    mine = {market for market in soccer.stored(ch, mark // 1000) if market.endswith(tag)}
    assert mine == {f"{name}-{tag}" for name in ("over", "yes", "draw", "lakers", "points", "down")}
    ours = {market: kind for market, kind in soccer.taken(ch, now).items() if market.endswith(tag)}
    assert ours == {f"over-{tag}": "totals", f"down-{tag}": "spreads"}  # the match winner is a day too late
    books = [row for row in prices.books(ch, mark // 1000, 1_000) if row["asset"].endswith(tag)]
    assert sorted(books, key=lambda row: row["asset"]) == [
        {"kind": "totals", "asset": f"over-0-{tag}", "bid": None, "ask": 970_000, "price": 485_000},
        {"kind": "moneyline", "asset": f"yes-0-{tag}", "bid": None, "ask": 970_000, "price": 485_000},
    ]
    asset = f"over-0-{tag}"
    # What it had ten minutes before, and every change until ten minutes after
    around = [(-1200.0, 495_000), (60.0, 500_000), (120.0, 735_000)]
    assert prices.changes(ch, asset, mark // 1000) == around
    assert prices.changes(ch, asset, mark // 1000, 3_600) == [(-1800.0, 490_000), *around]
    assert prices.changes(ch, asset, mark // 1000 + 7 * 86_400) == []
    # How long it had been the same, and stayed so
    assert prices.quiet(ch, asset, mark // 1000) == (20, 1)
    assert prices.quiet(ch, "unknown", mark // 1000) == (None, None)


def test_a_days_completeness_is_counted_per_lane_and_matches_the_gaps_table():
    """Yesterday with two lanes: lane 1 lost half an hour, and three of its connections closed."""
    ch = clickhouse()
    apply_schema(ch)
    tag = uuid.uuid4().hex[:8]
    day = 24 * HOUR
    yesterday = (int(time.time() * 1000) // day - 1) * day
    ch.query("DELETE FROM pm.coverage_1m WHERE lane != 1000")  # the other test's lane would count as one
    coverage = [
        derived.coverage_1m(
            lane, yesterday + minute * MIN, 100, books=50, unsynced=50 if lane and minute < 141 else 0
        )
        for lane in (0, 1)
        for minute in range(1_440)
        if not (lane == 1 and 600 <= minute < 630)
    ]
    gaps = [
        derived.session_gap(f"l1c-{tag}-{n}", (yesterday + n * HOUR) * 1_000_000, end * 1_000_000, "1006")
        for n, end in (
            (1, yesterday + HOUR + 2_500),
            (2, yesterday + 2 * HOUR + 4_000),
            (23, yesterday + day),
        )
    ]
    market_id = next(str(n) for n in range(100) if lanes.lane_of(str(n), 2) == 1)
    info = {"condition_id": f"m-{tag}", "id": market_id, "question": "?", "category": "epl"}
    trades = [
        derived.trade(
            {"market": f"m-{tag}", "asset_id": f"a-{tag}"}, 400_000, 5.0, yesterday + n, f"{tag}:{n}"
        )
        for n in range(7)
    ]
    for table, rows in {
        "pm.coverage_1m": coverage,
        "pm.gaps": gaps,
        "pm.outcomes": [derived.outcome(f"a-{tag}", 0, "Yes", info, 1)],
        "pm.trades": trades,
    }.items():
        ch.insert(table, [orjson.dumps(row) for row in rows])
    ch.query("SYSTEM REFRESH VIEW pm.count_coverage")
    ch.query("SYSTEM WAIT VIEW pm.count_coverage")

    where = f"day = toDate(fromUnixTimestamp64Milli({yesterday}, 'UTC'))"
    found = ch.query(
        "SELECT lane, minutes_streaming, gaps, gap_seconds, round(unsynced_share, 4), trades_rows "  # noqa: S608
        f"FROM pm.coverage_daily FINAL WHERE {where} ORDER BY lane FORMAT TSV"
    ).splitlines()
    assert found[0].split("\t")[:2] == ["0", "1440"]
    # The gaps and the trades as their own tables have them, other tests' included
    listed = ch.query(
        "SELECT count(), sum(seconds) FROM pm.gaps FINAL WHERE conn LIKE 'l1c%' "  # noqa: S608
        f"AND intDiv(from_ns, 1000000) BETWEEN {yesterday} AND {yesterday + day - 1} FORMAT TSV"
    ).split()
    traded = ch.query(
        "SELECT count() FROM pm.trades WHERE asset_id IN "  # noqa: S608
        "(SELECT asset_id FROM pm.outcomes FINAL WHERE CRC32(market_id) % 2 = 1) "
        f"AND ts BETWEEN {yesterday} AND {yesterday + day - 1} FORMAT TSV"
    ).strip()
    assert int(listed[0]) >= 3 and int(traded) >= 7
    assert found[1].split("\t") == ["1", "1410", *listed, "0.1", traded]


def test_lost_time_is_counted_over_all_connections_and_the_whole_day():
    """A lane of its own, on three days a month ago: it started at 6:00 on the first, was restarted on
    the second, and one of its connections was down over the midnight after that."""
    ch = clickhouse()
    apply_schema(ch)
    lane = 100 + uuid.uuid4().int % 150
    day = 24 * HOUR
    first = (int(time.time() * 1000) // day - 30) * day
    second, third = first + day, first + 2 * day

    def gap(conn: int, closed: float, back: float, reason: str) -> dict[str, Any]:  # seconds from the second
        at = [int((second // 1000 + s) * 1_000_000_000) for s in (closed, back)]
        return derived.session_gap(f"l{lane}c00{conn}", *at, reason)

    noon = 12 * 3600
    gaps = [
        gap(0, noon, noon + 110, "stopped"),
        gap(1, noon + 1, noon + 115, "stopped"),
        gap(2, noon + 2, noon + 120, "stopped"),  # all three are down from here until the first is back
        gap(1, 86_390, 86_420, "4000 no PONG, but other frames"),
    ]
    minutes = [
        derived.coverage_1m(lane, at, 1000, updates=200, updates_late=late, connections=connections)
        for at, late, connections in (
            (first + 6 * HOUR, 0, 3),
            (second, 4, 3),
            (second + HOUR, 0, 5),
            (third, 0, 0),  # as before they were counted
        )
    ]
    ch.insert("pm.gaps", [orjson.dumps(row) for row in gaps])
    ch.insert("pm.coverage_1m", [orjson.dumps(row) for row in minutes])
    text = ch.query(
        "SELECT seconds, connections, seconds_lost, round(out_of_date, 6), seconds_down, cut_behind, late "  # noqa: S608
        f"FROM pm.lost_time WHERE lane = {lane} ORDER BY day FORMAT TSV"
    )
    assert text.splitlines()[:2] == [
        "64800\t3\t0\t0\t0\t0\t0",
        f"86400\t4\t352\t{round(352 / 4 / 86_400, 6)}\t108\t1\t0.01",
    ]
    assert text.splitlines()[2].split("\t")[2] == "20"  # the gap over midnight: its rest, and counted once
    assert text.splitlines()[2].split("\t")[5] == "0"


def test_the_report_reads_the_gaps_of_its_window():
    ch = clickhouse()
    apply_schema(ch)
    tag = uuid.uuid4().hex[:8]
    start = int(time.time()) - 40 * 86_400  # when no other test has gaps
    at = lambda seconds: (start + seconds) * 1_000_000_000  # noqa: E731
    rows = [
        derived.session_gap(f"l1c-{tag}-0", at(-60), at(-1), "1006"),  # over before it
        derived.session_gap(f"l1c-{tag}-1", at(-60), at(30), "1006"),  # still going on
        derived.session_gap(f"l1c-{tag}-2", at(10), at(12), None),
        derived.seq_gap("m", "a", "e", 5, 7, (start + 20) * 1000),
        derived.session_gap(f"l1c-{tag}-3", at(3600), at(3700), "1006"),  # after it
    ]
    ch.insert("pm.gaps", [orjson.dumps(row) for row in rows])
    session = {"kind": "session", "missing": 0}
    assert hostreport.read_gaps(ch, start, start + 3600) == [
        session
        | {"at": (start - 60) * 1000, "until": (start + 30) * 1000, "conn": f"l1c-{tag}-1", "reason": "1006"},
        session
        | {"at": (start + 10) * 1000, "until": (start + 12) * 1000, "conn": f"l1c-{tag}-2", "reason": ""},
        {
            "kind": "seq",
            "at": (start + 20) * 1000,
            "until": (start + 20) * 1000,
            "conn": "",
            "reason": "",
            "missing": 3,
        },
    ]


def test_the_report_says_how_long_rows_take_until_they_are_stored():
    ch = clickhouse()
    apply_schema(ch)
    tag, now = uuid.uuid4().hex[:8], int(time.time() * 1000)
    start = now // 1000 - 3000  # a time of its own, on whatever is there
    before = hostreport.until_stored(ch, start, start + 10).get("tob", {"rows": 0})["rows"]
    book = Book(f"a-{tag}")
    book.epoch = "e"
    book.load([{"price": "0.4", "size": "5"}], [])
    rows = []
    for seq in range(200):
        book.seq = seq
        rows.append(orjson.dumps(derived.tob(f"m-{tag}", book, start * 1000 + seq)))
    ch.insert("pm.tob", rows)
    found = hostreport.until_stored(ch, start, start + 10)["tob"]
    assert found["rows"] == before + 200
    assert found["p99"] == 30.0  # quantilesTiming goes up to half a minute; these took 50
    assert found["over_5_s_pct"] == 100.0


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

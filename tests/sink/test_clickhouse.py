"""The ClickHouse sink: rejected rows isolated, failures retried, offsets committed last."""

from __future__ import annotations

import re

import pytest

from pmrt.normalize.derived import TOPICS
from pmrt.sink.clickhouse import TABLE_FOR_TOPIC, InsertError, Loader, run, schema_statements
from pmrt.sink.report import IDENTITY, evaluate, per_day
from pmrt.verify_store import IDENTITY_SQL

BAD = InsertError(500, "Code: 27. DB::Exception: Cannot parse input: expected '\"' before: 'x'")
BUSY = InsertError(503, "Code: 241. DB::Exception: Memory limit (total) exceeded")


class FakeClickHouse:
    """Stores rows per table; rows in ``bad`` fail the whole insert they are in."""

    def __init__(self, *, bad: set[bytes] = frozenset(), failures: list[Exception] | None = None) -> None:
        self.bad = bad
        self.failures = list(failures or [])
        self.tables: dict[str, list[bytes]] = {}
        self.inserts = 0

    def insert(self, table: str, rows: list[bytes]) -> None:
        self.inserts += 1
        if self.failures:
            raise self.failures.pop(0)
        if any(row in self.bad for row in rows):
            raise BAD
        self.tables.setdefault(table, []).extend(rows)


class Msg:
    def __init__(self, topic: str, value: bytes) -> None:
        self._topic, self._value = topic, value

    def topic(self) -> str:
        return self._topic

    def value(self) -> bytes:
        return self._value

    def error(self) -> None:
        return None


class FakeConsumer:
    """Hands out batches, and records what had been stored at each commit."""

    def __init__(self, batches: list[list[Msg]], stored) -> None:
        self.batches = list(batches)
        self.stored = stored  # () -> rows stored so far
        self.consumed = 0
        self.commits: list[tuple[int, int]] = []  # (consumed, stored) at each commit

    def consume(self, num_messages: int, timeout: float) -> list[Msg]:
        batch = self.batches.pop(0) if self.batches else []
        self.consumed += len(batch)
        return batch

    def commit(self, asynchronous: bool = True) -> None:
        self.commits.append((self.consumed, self.stored()))


def rows(n: int, prefix: str = "r") -> list[bytes]:
    return [f'{{"id":"{prefix}{i}"}}'.encode() for i in range(n)]


def loader_for(clickhouse: FakeClickHouse, **kwargs):
    dead: list[tuple[str, bytes, str]] = []
    sleeps: list[float] = []
    loader = Loader(clickhouse, lambda t, r, e: dead.append((t, r, e)), sleep=sleeps.append, **kwargs)
    return loader, dead, sleeps


def test_every_topic_has_a_table_in_the_schema():
    created = {
        m.group(1) for s in schema_statements() if (m := re.match(r"CREATE TABLE IF NOT EXISTS (\S+)", s))
    }
    assert set(TABLE_FOR_TOPIC) == set(TOPICS.values())
    # Two more are filled by ClickHouse itself, every hour, from the others
    assert set(TABLE_FOR_TOPIC.values()) == created - {"pm.books_before_end", "pm.coverage_daily"}
    assert TABLE_FOR_TOPIC["pm.books_15m.v1"] == "pm.books_15m"
    assert TABLE_FOR_TOPIC["pm.liquidity_1h.v1"] == "pm.liquidity_1h"
    # And both checks on what's stored know what makes a row the same row in each
    assert set(IDENTITY) == set(IDENTITY_SQL) == set(TABLE_FOR_TOPIC.values())


def test_rejected_rows_are_isolated_and_the_rest_stored():
    batch = rows(100)
    bad = {batch[7], batch[63]}
    clickhouse = FakeClickHouse(bad=bad)
    loader, dead, sleeps = loader_for(clickhouse)
    assert loader.load({"pm.tob.v1": batch})
    assert {row for _, row, _ in dead} == bad
    assert all(table == "pm.tob" and "Code: 27" in error for table, _, error in dead)
    assert clickhouse.tables["pm.tob"] == [row for row in batch if row not in bad]  # order kept
    assert loader.stats.rows == {"pm.tob": 98} and loader.stats.dead_letters == 2
    assert sleeps == []  # bad input is never retried as a whole


@pytest.mark.parametrize("failure", [BUSY, ConnectionRefusedError(111, "refused"), TimeoutError()])
def test_server_and_network_failures_are_retried_with_backoff(failure):
    clickhouse = FakeClickHouse(failures=[failure] * 7)
    loader, dead, sleeps = loader_for(clickhouse, backoff_s=(1.0, 8.0))
    assert loader.load({"pm.trades.v1": rows(5)})
    assert sleeps == [1.0, 2.0, 4.0, 8.0, 8.0, 8.0, 8.0]  # doubling, capped
    assert clickhouse.tables["pm.trades"] == rows(5) and dead == []
    assert loader.stats.retries == 7


def test_bad_input_is_told_apart_from_a_busy_server():
    assert InsertError(400, "anything").bad_input
    assert BAD.bad_input
    assert InsertError(500, "Code: 117. DB::Exception: Unknown field found while parsing").bad_input
    assert not BUSY.bad_input
    assert not InsertError(502, "Bad Gateway").bad_input


def test_a_stop_during_retries_commits_nothing():
    clickhouse = FakeClickHouse(failures=[BUSY] * 100)
    stopping = []
    loader, _, _ = loader_for(clickhouse, stop=lambda: bool(stopping))
    loader.sleep = lambda s: stopping.append(True)
    consumer = FakeConsumer([[Msg("pm.tob.v1", r) for r in rows(3)]], lambda: 0)
    run(consumer, loader, lambda: False, max_rows=1)
    assert consumer.commits == []  # the batch is loaded again after a restart


def test_offsets_are_committed_only_after_their_rows_are_stored():
    clickhouse = FakeClickHouse()
    loader, _, _ = loader_for(clickhouse)
    batches = [
        [Msg("pm.tob.v1", r) for r in rows(3, "a")],
        [Msg("pm.trades.v1", r) for r in rows(2, "b")] + [Msg("pm.depth_1m.v1", r) for r in rows(2, "c")],
        [Msg("pm.tob.v1", r) for r in rows(1, "d")],
    ]
    consumer = FakeConsumer(batches, lambda: sum(len(v) for v in clickhouse.tables.values()))
    run(consumer, loader, lambda: not consumer.batches, max_rows=2, max_wait_s=0)
    assert consumer.commits and all(consumed == stored for consumed, stored in consumer.commits)
    assert consumer.commits[-1] == (8, 8)
    assert loader.stats.rows == {"pm.tob": 4, "pm.trades": 2, "pm.depth_1m": 2}


def test_report_checks_agree_only_when_every_count_matches():
    topics = {"pm.tob.v1": 10, "pm.trades.v1": 2, "pm.dlq.v1": 0}
    tables = {
        "pm.tob": {"rows": 10, "distinct_rows": 9, "rows_final": 9},
        "pm.trades": {"rows": 2, "distinct_rows": 2, "rows_final": 2},
    }
    sink = {"rows": {"pm.tob": 10, "pm.trades": 2}, "dead_letters": 0}
    good = evaluate(topics, tables, {"published": 12}, sink)
    assert good["ok"] and good["duplicates_absorbed"] == {"pm.tob": 1, "pm.trades": 0}

    lost = evaluate(topics, tables, {"published": 12}, {"rows": {"pm.tob": 9, "pm.trades": 2}})
    assert not lost["ok"] and not lost["checks"]["sink_loaded_every_message"]
    twice = evaluate(
        topics, {"pm.tob": {"rows": 10, "distinct_rows": 9, "rows_final": 10}}, {"published": 12}, sink
    )
    assert not twice["checks"]["no_row_stored_twice"]
    dlq = evaluate({**topics, "pm.dlq.v1": 1}, tables, {"published": 12}, sink)
    assert not dlq["checks"]["nothing_dead_lettered"]
    named = evaluate(topics, tables, {"published": 12}, sink, {"tokens_without_a_name_row": 0})
    assert named["ok"] and named["checks"]["every_token_named"] is True
    unnamed = evaluate(topics, tables, {"published": 12}, sink, {"tokens_without_a_name_row": 3})
    assert not unnamed["ok"] and unnamed["checks"]["every_token_named"] is False


def test_per_day_estimates_scale_by_rate_minute_or_boundary():
    storage = {"rows": 1_000, "bytes_on_disk": 50_000}
    tob = per_day("pm.tob", {"distinct_rows": 1_000, "storage": storage}, span_s=100)
    assert tob == {"rows": 864_000, "gb_on_disk": 0.04, "bytes_per_row": 50.0}
    depth = per_day(
        "pm.depth_1m", {"distinct_rows": 1_000, "distinct_times": 2, "storage": storage}, span_s=100
    )
    assert depth["rows"] == 500 * 1_440
    books = per_day(
        "pm.books_15m", {"distinct_rows": 1_000, "distinct_times": 1, "storage": storage}, span_s=100
    )
    assert books["rows"] == 1_000 * 96
    hourly = per_day(
        "pm.liquidity_1h", {"distinct_rows": 1_000, "distinct_times": 1, "storage": storage}, span_s=100
    )
    assert hourly["rows"] == 1_000 * 24
    assert per_day("pm.gaps", {"distinct_rows": 0}, span_s=100) is None
    # A table ClickHouse fills itself (every hour, at :20) has a size and no count
    assert per_day("pm.books_before_end", {"storage": storage}, span_s=100) is None


def test_report_without_service_counts_skips_only_the_checks_that_need_them():
    topics = {"pm.tob.v1": 10, "pm.dlq.v1": 0}
    tables = {"pm.tob": {"rows": 12, "distinct_rows": 10, "rows_final": 10}}
    result = evaluate(topics, tables, None, None)
    assert result["ok"]
    assert result["checks"]["published_rows_all_on_topics"] is None
    assert result["checks"]["sink_loaded_every_message"] is None
    assert result["checks"]["every_token_named"] is None
    assert result["checks"]["no_row_stored_twice"] is True

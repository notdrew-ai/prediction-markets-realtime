"""Checks a pipeline run end to end, and sizes what it stored.

After capture, the normalizer and the sink have stopped, it compares four counts that
must agree, and fails (exit code 1) if they don't:

- every derived row the normalizer published is in its topic (``published`` = the
  messages on the derived topics);
- the sink loaded every one of those messages (rows stored + rows dead-lettered);
- no row is stored twice once ReplacingMergeTree's merge is applied (``FINAL``): rows
  after ``FINAL`` equal distinct row identities;
- nothing went to the dead-letter topic;
- every token with books or trades stored has a row in ``pm.outcomes``, so dashboards
  can show its market's question and its outcome's name.

It also reports what was stored: rows, distinct rows, duplicates absorbed, how long an
event took from Polymarket's own timestamp to being stored in ClickHouse, and (with
``--optimize``, after merging every table down) bytes on disk per table and per column
with an estimate per day. Aggregates only; no market data is written.

Run: ``uv run python -m pmrt.sink.report --normalizer-summary out/normalizer.json
--sink-summary out/sink.json --out out/pipeline.json``
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from pmrt.kafka import client_config
from pmrt.normalize.derived import TOPICS
from pmrt.sink.clickhouse import DLQ_TOPIC, TABLE_FOR_TOPIC, ClickHouseHttp

DAY_S = 86_400
WARM_UP_MS = 120_000  # left out of latency: the snapshot burst while every connection opens
# How each table grows: per second of events, or per minute, quarter-hour or hour.
TIME_COLUMN = {
    "pm.trades": "ts",
    "pm.tob": "ts",
    "pm.depth_1m": "minute",
    "pm.books_15m": "at",
    "pm.liquidity_1h": "at",
    "pm.coverage_1m": "minute",
}
TIMES_A_DAY = {"pm.depth_1m": 1_440, "pm.books_15m": 96, "pm.liquidity_1h": 24, "pm.coverage_1m": 1_440}
# What makes a row the same row: the sorting key, which is also what the id is made of.
IDENTITY = {
    "pm.trades": "id",
    "pm.tob": "(asset_id, ts, epoch, seq)",
    "pm.depth_1m": "(asset_id, minute)",
    "pm.books_15m": "(asset_id, at)",
    "pm.liquidity_1h": "(asset_id, at)",
    "pm.coverage_1m": "(lane, minute)",
    "pm.gaps": "id",
    "pm.lifecycle": "id",
    "pm.outcomes": "asset_id",
}
# Reference data: one row per token, not a stream, so it has no rate per day.
NOT_PER_DAY = {"pm.outcomes"}


def topic_messages(brokers: str, topics: Sequence[str]) -> dict[str, int]:
    """Messages on each topic (high minus low watermark, summed over partitions)."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(client_config(brokers, **{"group.id": "pmrt-report", "enable.auto.commit": False}))
    try:
        metadata = consumer.list_topics(timeout=30)
        counts = {}
        for topic in topics:
            total = 0
            for partition in metadata.topics[topic].partitions if topic in metadata.topics else {}:
                low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=30)
                total += high - low
            counts[topic] = total
        return counts
    finally:
        consumer.close()


def table_stats(clickhouse: ClickHouseHttp) -> dict[str, dict[str, Any]]:
    stats: dict[str, dict[str, Any]] = {}
    for table in TABLE_FOR_TOPIC.values():
        # Table and column names come from this module's constants, never from input.
        row = _one(
            clickhouse,
            f"SELECT count() AS rows, uniqExact({IDENTITY[table]}) AS distinct_rows, "  # noqa: S608
            f"(SELECT count() FROM {table} FINAL) AS rows_final FROM {table}",
        )
        column = TIME_COLUMN.get(table)
        if column and row["rows"]:
            row |= _one(
                clickhouse,
                f"SELECT min({column}) AS first_ms, max({column}) AS last_ms, "  # noqa: S608
                f"uniqExact({column}) AS distinct_times FROM {table}",
            )
        stats[table] = row
    return stats


def storage(clickhouse: ClickHouseHttp, optimize: bool) -> dict[str, dict[str, Any]]:
    """Bytes per table and per column. With ``optimize``, every table is merged down first
    (``OPTIMIZE ... FINAL``), so the sizes are what merged parts take, not the many small
    parts a short run leaves behind."""
    if optimize:
        for table in TABLE_FOR_TOPIC.values():
            clickhouse.query(f"OPTIMIZE TABLE {table} FINAL")
    out: dict[str, dict[str, Any]] = {}
    for part in _rows(
        clickhouse,
        "SELECT concat(database, '.', table) AS name, count() AS parts, sum(rows) AS rows, "
        "sum(bytes_on_disk) AS bytes_on_disk, sum(data_compressed_bytes) AS compressed, "
        "sum(data_uncompressed_bytes) AS uncompressed FROM system.parts "
        "WHERE active AND database = 'pm' GROUP BY name",
    ):
        out[part.pop("name")] = {"merged": optimize, **part, "columns": {}}
    for column in _rows(
        clickhouse,
        "SELECT concat(database, '.', table) AS tbl, name AS col, data_compressed_bytes AS compressed, "
        "data_uncompressed_bytes AS uncompressed FROM system.columns "
        "WHERE database = 'pm' AND data_uncompressed_bytes > 0 ORDER BY compressed DESC",
    ):
        if column["tbl"] in out:
            out[column.pop("tbl")]["columns"][column.pop("col")] = column
    return out


def latency(clickhouse: ClickHouseHttp) -> dict[str, Any]:
    """Polymarket's event timestamp to the row being stored, in milliseconds, after the
    first two minutes. It includes the source's own lag (event time to receive), which
    the normalizer measures separately."""
    out = {}
    for table in ("pm.tob", "pm.trades"):
        out[table] = _one(
            clickhouse,
            "SELECT count() AS rows, "  # noqa: S608 (a constant table name)
            "quantilesExact(0.5, 0.9, 0.99, 0.999)(toUnixTimestamp64Milli(_inserted) - ts) AS ms "
            f"FROM {table} WHERE ts >= (SELECT min(ts) FROM {table}) + {WARM_UP_MS}",
        )
    return out


def names(clickhouse: ClickHouseHttp) -> dict[str, Any]:
    """How many tokens with books or trades stored have no row in ``pm.outcomes``, and how
    many rows there lack a name (Polymarket's listing didn't line its outcomes up)."""
    seen = _one(
        clickhouse,
        "SELECT count() AS tokens, countIf(asset_id NOT IN (SELECT asset_id FROM pm.outcomes)) AS unnamed "
        "FROM (SELECT DISTINCT asset_id FROM pm.tob UNION DISTINCT SELECT DISTINCT asset_id FROM pm.trades)",
    )
    rows = _one(
        clickhouse,
        "SELECT count() AS tokens, uniqExact(market) AS markets, "
        "countIf(outcome IS NULL) AS outcome_missing, countIf(question IS NULL) AS question_missing "
        "FROM pm.outcomes FINAL",
    )
    return {
        "tokens_with_data": seen.get("tokens", 0),
        "tokens_without_a_name_row": seen.get("unnamed", 0),
        "named": rows,
    }


def per_day(table: str, stats: dict[str, Any], span_s: float) -> dict[str, Any] | None:
    """Rows and bytes per day from a short run: by event rate, per minute or per boundary."""
    storage = stats.get("storage")
    if not storage or not storage.get("rows") or span_s <= 0 or table in NOT_PER_DAY:
        return None
    if "distinct_rows" not in stats:
        return None  # one ClickHouse fills itself, from a topic's table: sized, not counted
    bytes_per_row = storage["bytes_on_disk"] / storage["rows"]
    if table in TIMES_A_DAY:
        rows_per_day = stats["distinct_rows"] / max(stats.get("distinct_times", 1), 1) * TIMES_A_DAY[table]
    else:
        rows_per_day = stats["distinct_rows"] / span_s * DAY_S
    return {
        "rows": round(rows_per_day),
        "gb_on_disk": round(rows_per_day * bytes_per_row / 1e9, 2),
        "bytes_per_row": round(bytes_per_row, 1),
    }


def evaluate(
    topics: dict[str, int],
    tables: dict[str, dict[str, Any]],
    normalizer: dict[str, Any] | None,
    sink: dict[str, Any] | None,
    named: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """The checks; the two that need a service's own counts are skipped (``None``) without
    them, as after a test that restarts the services, and so is the names check without
    its counts."""
    derived_topics = sum(count for topic, count in topics.items() if topic != DLQ_TOPIC)
    sink = sink or {}
    sink_rows = sum(sink.get("rows", {}).values())
    checks: dict[str, bool | None] = {
        "published_rows_all_on_topics": normalizer.get("published") == derived_topics if normalizer else None,
        "sink_loaded_every_message": sink_rows + sink.get("dead_letters", 0) == derived_topics
        if sink
        else None,
        "no_row_stored_twice": all(
            t.get("rows_final") == t.get("distinct_rows") for t in tables.values() if "distinct_rows" in t
        ),
        "nothing_dead_lettered": topics.get(DLQ_TOPIC, 0) == 0,
        "every_token_named": named["tokens_without_a_name_row"] == 0 if named else None,
    }
    return {
        "ok": all(v for v in checks.values() if v is not None),
        "checks": checks,
        "derived_messages": derived_topics,
        "sink_rows": sink_rows,
        "duplicates_absorbed": {
            table: sink.get("rows", {}).get(table, 0) - stats.get("distinct_rows", 0)
            for table, stats in tables.items()
            if "distinct_rows" in stats
        },
    }


def merge_normalizers(summaries: list[dict[str, Any]]) -> dict[str, Any]:
    """One summary for every lane's normalizer: the checks need only the rows published."""
    if len(summaries) == 1:
        return summaries[0]
    return {"published": sum(s.get("published", 0) for s in summaries), "lanes": len(summaries)}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--brokers", default=os.environ.get("KAFKA_BROKERS", "127.0.0.1:19092"))
    parser.add_argument("--clickhouse-url", default=os.environ.get("CLICKHOUSE_URL", "http://127.0.0.1:8123"))
    parser.add_argument("--normalizer-summary", type=Path, action="append", help="once per lane's normalizer")
    parser.add_argument("--sink-summary", type=Path, default=None)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--optimize", action="store_true", help="merge every table before sizing it")
    args = parser.parse_args(argv)

    clickhouse = ClickHouseHttp(
        args.clickhouse_url,
        os.environ.get("CLICKHOUSE_USER", "pmrt"),
        os.environ.get("CLICKHOUSE_PASSWORD", ""),
    )
    normalizer = (
        merge_normalizers([json.loads(p.read_text()) for p in args.normalizer_summary])
        if args.normalizer_summary
        else None
    )
    sink = json.loads(args.sink_summary.read_text()) if args.sink_summary else None
    topics = topic_messages(args.brokers, [*TOPICS.values(), DLQ_TOPIC])
    tables = table_stats(clickhouse)
    named = names(clickhouse)
    checked = evaluate(topics, tables, normalizer, sink, named)  # before any merge changes the counts
    event_to_stored = latency(clickhouse)
    for table, sizes in storage(clickhouse, args.optimize).items():
        tables.setdefault(table, {})["storage"] = sizes
    tob = tables.get("pm.tob", {})
    span_s = (tob.get("last_ms", 0) - tob.get("first_ms", 0)) / 1000
    result = {
        **checked,
        "topics": topics,
        "tables": tables,
        "event_span_seconds": span_s,
        "per_day_estimate": {table: per_day(table, stats, span_s) for table, stats in tables.items()},
        "event_to_stored_ms_after_warm_up": event_to_stored,
        "names": named,
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(json.dumps({k: result[k] for k in ("ok", "checks", "derived_messages", "sink_rows")}, indent=2))
    if not result["ok"]:
        failed = [k for k, v in result["checks"].items() if v is False]
        print("::error::pipeline check failed: " + ", ".join(failed))
        return 1
    return 0


def _rows(clickhouse: ClickHouseHttp, sql: str) -> list[dict[str, Any]]:
    text = clickhouse.query(sql + " FORMAT JSONEachRow")
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def _one(clickhouse: ClickHouseHttp, sql: str) -> dict[str, Any]:
    rows = _rows(clickhouse, sql)
    return rows[0] if rows else {}


if __name__ == "__main__":
    sys.exit(main())

"""Checks a pipeline run end to end, and sizes what it stored.

After capture, the normalizer and the sink have stopped, it compares four counts that
must agree, and fails (exit code 1) if they don't:

- every derived row the normalizer published is in its topic (``published`` = the
  messages on the derived topics);
- the sink loaded every one of those messages (rows stored + rows dead-lettered);
- no id is stored twice once ReplacingMergeTree's merge is applied (``FINAL``);
- nothing went to the dead-letter topic.

It also reports what was stored: rows, distinct ids, duplicates absorbed, bytes on disk
per table with an estimate per day, and how long an event took from Polymarket's own
timestamp to being stored in ClickHouse. Aggregates only; no market data is written.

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
# How each table grows: per second of events, per minute, or per quarter-hour boundary.
TIME_COLUMN = {"pm.trades": "ts", "pm.tob": "ts", "pm.depth_1m": "minute", "pm.books_15m": "at"}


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
            "SELECT count() AS rows, uniqExact(id) AS ids, "  # noqa: S608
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
    parts = _rows(
        clickhouse,
        "SELECT concat(database, '.', table) AS name, count() AS parts, sum(rows) AS rows, "
        "sum(bytes_on_disk) AS bytes_on_disk, sum(data_compressed_bytes) AS compressed, "
        "sum(data_uncompressed_bytes) AS uncompressed FROM system.parts "
        "WHERE active AND database = 'pm' GROUP BY name",
    )
    for part in parts:
        stats.setdefault(part.pop("name"), {})["storage"] = part
    return stats


def latency(clickhouse: ClickHouseHttp) -> dict[str, Any]:
    """Polymarket's event timestamp to the row being stored, in milliseconds."""
    out = {}
    for table in ("pm.tob", "pm.trades"):
        out[table] = _one(
            clickhouse,
            "SELECT count() AS rows, "  # noqa: S608 (a constant table name)
            f"quantilesExact(0.5, 0.9, 0.99)(toUnixTimestamp64Milli(_inserted) - ts) AS ms FROM {table}",
        )
    return out


def per_day(table: str, stats: dict[str, Any], span_s: float) -> dict[str, Any] | None:
    """Rows and bytes per day from a short run: by event rate, per minute or per boundary."""
    storage = stats.get("storage")
    if not storage or not storage.get("rows") or span_s <= 0:
        return None
    bytes_per_row = storage["bytes_on_disk"] / storage["rows"]
    if table == "pm.depth_1m":
        rows_per_day = stats["ids"] / max(stats.get("distinct_times", 1), 1) * 1_440
    elif table == "pm.books_15m":
        rows_per_day = stats["ids"] / max(stats.get("distinct_times", 1), 1) * 96
    else:
        rows_per_day = stats["ids"] / span_s * DAY_S
    return {
        "rows": round(rows_per_day),
        "gb_on_disk": round(rows_per_day * bytes_per_row / 1e9, 2),
        "bytes_per_row": round(bytes_per_row, 1),
    }


def evaluate(
    topics: dict[str, int],
    tables: dict[str, dict[str, Any]],
    normalizer: dict[str, Any],
    sink: dict[str, Any],
) -> dict[str, Any]:
    derived_topics = sum(count for topic, count in topics.items() if topic != DLQ_TOPIC)
    sink_rows = sum(sink.get("rows", {}).values())
    checks = {
        "published_rows_all_on_topics": normalizer.get("published") == derived_topics,
        "sink_loaded_every_message": sink_rows + sink.get("dead_letters", 0) == derived_topics,
        "no_id_stored_twice": all(t.get("rows_final") == t.get("ids") for t in tables.values() if "ids" in t),
        "nothing_dead_lettered": topics.get(DLQ_TOPIC, 0) == 0,
    }
    return {
        "ok": all(checks.values()),
        "checks": checks,
        "derived_messages": derived_topics,
        "sink_rows": sink_rows,
        "duplicates_absorbed": {
            table: sink.get("rows", {}).get(table, 0) - stats.get("ids", 0)
            for table, stats in tables.items()
            if "ids" in stats
        },
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--brokers", default=os.environ.get("KAFKA_BROKERS", "127.0.0.1:19092"))
    parser.add_argument("--clickhouse-url", default=os.environ.get("CLICKHOUSE_URL", "http://127.0.0.1:8123"))
    parser.add_argument("--normalizer-summary", type=Path, required=True)
    parser.add_argument("--sink-summary", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)

    clickhouse = ClickHouseHttp(
        args.clickhouse_url,
        os.environ.get("CLICKHOUSE_USER", "pmrt"),
        os.environ.get("CLICKHOUSE_PASSWORD", ""),
    )
    normalizer = json.loads(args.normalizer_summary.read_text())
    sink = json.loads(args.sink_summary.read_text())
    topics = topic_messages(args.brokers, [*TOPICS.values(), DLQ_TOPIC])
    tables = table_stats(clickhouse)
    tob = tables.get("pm.tob", {})
    span_s = (tob.get("last_ms", 0) - tob.get("first_ms", 0)) / 1000
    result = {
        **evaluate(topics, tables, normalizer, sink),
        "topics": topics,
        "tables": tables,
        "event_span_seconds": span_s,
        "per_day_estimate": {table: per_day(table, stats, span_s) for table, stats in tables.items()},
        "event_to_stored_ms": latency(clickhouse),
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(json.dumps({k: result[k] for k in ("ok", "checks", "derived_messages", "sink_rows")}, indent=2))
    if not result["ok"]:
        print("::error::pipeline check failed: " + ", ".join(k for k, v in result["checks"].items() if not v))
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

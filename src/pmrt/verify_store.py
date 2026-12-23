"""Check that ClickHouse holds exactly the rows the raw topic implies: none missing, none twice.

Replays the raw topic (start to the end offsets seen when it began) through the same
``Processor`` the normalizer runs, and collects every derived row's identity per table.
Then, per table, it compares two numbers with what ClickHouse holds after ``FINAL``:
the count of distinct identities, and a fingerprint of them (the sum of each identity's
MD5, first 8 bytes read little-endian, modulo 2^64). ClickHouse computes the same
fingerprint with ``MD5()``, so equal counts and fingerprints mean every row the raw data
implies is stored, and stored once (up to a 64-bit hash collision).

It doesn't read any service's counters, so it holds across crashes and restarts: the
chaos test runs it after killing each service in turn. It compares whole tables, so it
is meant for a database that only these raw topics have written to (CI, the smoke and
chaos tests).

With lanes, give every lane's raw topic (``--topic`` once per lane): each replays through
a processor of its own, as each lane's normalizer did, into one set of expected rows.

Run: ``uv run python -m pmrt.verify_store --out out/store.json``
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from pmrt.capture.frames import RAW_TOPIC
from pmrt.normalize.derived import TOPICS
from pmrt.normalize.processor import Processor
from pmrt.normalize.replay import replay
from pmrt.sink.clickhouse import TABLE_FOR_TOPIC, ClickHouseHttp

MASK = (1 << 64) - 1

# A row's identity, as text, the same way on both sides: the columns that make it the
# same row (each table's sorting key), joined with "|".
IDENTITY_SQL = {
    "pm.tob": "concat(asset_id, '|', toString(ts), '|', epoch, '|', toString(seq))",
    "pm.depth_1m": "concat(asset_id, '|', toString(minute))",
    "pm.books_15m": "concat(asset_id, '|', toString(at))",
    "pm.liquidity_1h": "concat(asset_id, '|', toString(at))",
    "pm.coverage_1m": "concat(toString(lane), '|', toString(minute))",
    "pm.trades": "toString(id)",
    "pm.gaps": "toString(id)",
    "pm.lifecycle": "toString(id)",
    "pm.outcomes": "asset_id",
}


def _or(value: Any, default: Any) -> Any:
    return default if value is None else value


IDENTITY: dict[str, Callable[[dict[str, Any]], str]] = {
    "pm.tob": lambda r: f"{r['asset_id']}|{_or(r['ts'], 0)}|{_or(r['epoch'], '')}|{_or(r['seq'], 0)}",
    "pm.depth_1m": lambda r: f"{r['asset_id']}|{r['minute']}",
    "pm.books_15m": lambda r: f"{r['asset_id']}|{r['at']}",
    "pm.liquidity_1h": lambda r: f"{r['asset_id']}|{r['at']}",
    "pm.coverage_1m": lambda r: f"{r['lane']}|{r['minute']}",
    "pm.trades": lambda r: r["id"],
    "pm.gaps": lambda r: r["id"],
    "pm.lifecycle": lambda r: r["id"],
    "pm.outcomes": lambda r: r["asset_id"],
}


def fingerprint(identity: str) -> int:
    return int.from_bytes(hashlib.md5(identity.encode()).digest()[:8], "little")  # noqa: S324 (not security)


class Expected:
    """Collects the distinct identities of every derived row, per table, as fingerprints."""

    def __init__(self, keep: Callable[[str, dict[str, Any]], bool] = lambda table, row: True) -> None:
        self.keep = keep
        self.seen: dict[str, set[int]] = {table: set() for table in TABLE_FOR_TOPIC.values()}

    def __call__(self, kind: str, row: dict[str, Any]) -> None:
        table = TABLE_FOR_TOPIC[TOPICS[kind]]
        if self.keep(table, row):
            self.seen[table].add(fingerprint(IDENTITY[table](row)))

    def tables(self) -> dict[str, dict[str, int]]:
        return {table: {"rows": len(s), "fingerprint": sum(s) & MASK} for table, s in self.seen.items()}


def stored(clickhouse: ClickHouseHttp, where: dict[str, str] | None = None) -> dict[str, dict[str, int]]:
    out = {}
    for table, identity in IDENTITY_SQL.items():
        condition = f" WHERE {where[table]}" if where and table in where else ""
        text = clickhouse.query(
            "SELECT count() AS rows, "  # noqa: S608 (constant table names; `where` is the caller's)
            f"sumWithOverflow(reinterpretAsUInt64(substring(MD5({identity}), 1, 8))) AS fingerprint "
            f"FROM {table} FINAL{condition} FORMAT JSONEachRow"
        )
        row = json.loads(text) if text.strip() else {"rows": 0, "fingerprint": 0}
        out[table] = {"rows": int(row["rows"]), "fingerprint": int(row["fingerprint"]) & MASK}
    return out


def compare(expected: dict[str, dict[str, int]], actual: dict[str, dict[str, int]]) -> dict[str, Any]:
    tables = {}
    for table in IDENTITY_SQL:
        want, got = expected.get(table, {"rows": 0, "fingerprint": 0}), actual[table]
        tables[table] = {
            "expected_rows": want["rows"],
            "stored_rows": got["rows"],
            "missing_or_extra": got["rows"] - want["rows"],
            "same_rows": want == got,
        }
    return {"ok": all(t["same_rows"] for t in tables.values()), "tables": tables}


def replay_all(
    brokers: str,
    topics: Sequence[str],
    expected: Expected,
    timeout_s: float,
    replayer: Callable[[str, str, Processor, float], int] = replay,
) -> dict[str, int]:
    """Replay each raw topic (lane 0's, lane 1's, ...) through its own processor into
    ``expected``; records per topic."""
    replayed = {}
    for lane, topic in enumerate(topics):
        processor = Processor(expected, lane=lane)
        replayed[topic] = replayer(brokers, topic, processor, timeout_s)
        processor.finish()
    return replayed


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--brokers", default=os.environ.get("KAFKA_BROKERS", "127.0.0.1:19092"))
    parser.add_argument("--topic", action="append", help=f"a raw topic, once per lane (default: {RAW_TOPIC})")
    parser.add_argument("--clickhouse-url", default=os.environ.get("CLICKHOUSE_URL", "http://127.0.0.1:8123"))
    parser.add_argument("--timeout-s", type=float, default=1800.0)
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args(argv)

    expected = Expected()
    started = time.monotonic()
    replayed = replay_all(args.brokers, args.topic or [RAW_TOPIC], expected, args.timeout_s)
    clickhouse = ClickHouseHttp(
        args.clickhouse_url,
        os.environ.get("CLICKHOUSE_USER", "pmrt"),
        os.environ.get("CLICKHOUSE_PASSWORD", ""),
    )
    result = {
        "raw_records_replayed": sum(replayed.values()),
        "raw_records_by_topic": replayed,
        "replay_seconds": round(time.monotonic() - started, 1),
        **compare(expected.tables(), stored(clickhouse)),
    }
    text = json.dumps(result, indent=2, sort_keys=True)
    print(text)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n")
    if not result["ok"]:
        print("::error::ClickHouse doesn't hold exactly the rows the raw topic implies")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

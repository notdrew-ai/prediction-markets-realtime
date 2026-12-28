"""Is the price in the store the one in Polymarket's own history?

My first project's forecasts come from that history (its Data API): a point every 12 hours, at 00:00
and 12:00 UTC. The store has every book on the hour, and ``history_price`` makes the same price out of
it (ADR 0034). This takes soccer's books of one of those times from the store, asks Polymarket for the
same tokens, and compares.

    python -m pmrt.prices [--at 2026-12-30T12:00Z]

The Server workflow's ``data`` runs it (infra/vm/data.sh). It prints counts, and no prices.

A bucket's point is the first price Polymarket saw in those 12 hours, and it sees one when a book
changes. So a book that stood still has no point, and one that stood still for a while after the mark
has the price of its first change. That's what a price that differs is compared with next.

The points come late: on 2026-12-28 at 20:41 UTC the newest ones were from the day before at 12:00. So
without ``--at`` it goes back until it finds a time that Polymarket has.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
import urllib.error
from collections import Counter, defaultdict
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import Any

import orjson

from pmrt import measure, soccer
from pmrt.normalize.derived import CENT, SCALE
from pmrt.sink.clickhouse import ClickHouseHttp

HISTORY_URL = "https://data-api.polymarket.com/v2/prices-history"
BUCKET_S = 43_200  # 12 hours
MARKS_BACK = 6  # how many of them it goes back at most: three days
PROBE = 4  # books of each kind that show whether Polymarket has a time yet
EACH = 250  # books of each kind
AT_ONCE, PAUSE_S = 4, 0.8  # five requests a second, like the first project

Row = dict[str, Any]
History = Callable[[str], list[dict[str, Any]] | None]


def books(clickhouse: ClickHouseHttp, at_s: int, each: int) -> list[Row]:
    """First outcomes' books at that time, chosen by a hash: always the same ones."""
    kinds = ", ".join(f"'{kind}'" for kind in soccer.KINDS)
    text = clickhouse.query(
        "SELECT o.kind AS kind, l.asset_id AS asset, l.bid AS bid, l.ask AS ask, l.history_price AS price "  # noqa: S608
        "FROM (SELECT asset_id, bid, ask, history_price, at, synced FROM pm.liquidity_1h FINAL "
        f"WHERE at = {at_s * 1000}) AS l INNER JOIN (SELECT asset_id, assumeNotNull(kind) AS kind "
        f"FROM pm.outcomes FINAL WHERE outcome_index = 0 AND (kind IN ({kinds}) "
        f"OR (kind = '{soccer.WINNERS}' AND outcome = 'Yes'))) AS o ON o.asset_id = l.asset_id "
        f"WHERE l.synced ORDER BY cityHash64(l.asset_id) LIMIT {each} BY kind FORMAT JSONEachRow"
    )
    return [orjson.loads(line) for line in text.splitlines() if line]


def first_changes(clickhouse: ClickHouseHttp, assets: list[str], at_s: int) -> dict[str, int]:
    """The price each book had after its first change in the 12 hours that began then."""
    if not assets:
        return {}
    wanted = ", ".join(f"'{asset}'" for asset in assets)
    text = clickhouse.query(
        "SELECT asset_id AS asset, argMin((bid, ask), (ts, seq)) AS top FROM pm.tob "  # noqa: S608
        f"WHERE asset_id IN ({wanted}) AND ts >= {at_s * 1000} AND ts < {(at_s + BUCKET_S) * 1000} "
        "GROUP BY asset_id FORMAT JSONEachRow"
    )
    rows = [orjson.loads(line) for line in text.splitlines() if line]
    return {row["asset"]: middle(*row["top"]) for row in rows}


def middle(bid: int | None, ask: int | None) -> int:
    return ((bid or 0) + (SCALE if ask is None else ask)) // 2


def history(token: str) -> list[dict[str, Any]] | None:
    """What Polymarket's Data API has of a token, as the first project asks for it."""
    time.sleep(PAUSE_S)
    params = {"token_id": token, "interval": "max", "bucket_seconds": BUCKET_S}
    try:
        return measure.http_get_json(HISTORY_URL, params).get("data") or []
    except urllib.error.HTTPError:
        return None


def point(points: list[dict[str, Any]] | None, at_s: int) -> int | None:
    """The price of the bucket that begins then, in millionths."""
    for found in points or ():
        if found["timestamp"] == at_s and found["resolution_seconds"] == BUCKET_S:
            return round(float(found["price"]) * SCALE)
    return None


def compare(rows: list[Row], points: dict[str, int | None], later: dict[str, int]) -> dict[str, Counter[str]]:
    """Per kind, how the store's price and Polymarket's compare."""
    found: dict[str, Counter[str]] = defaultdict(Counter)
    for row in rows:
        kind = soccer.KINDS.get(row["kind"], "match winners")
        theirs, ours = points.get(row["asset"]), row["price"]
        if theirs is None or ours is None:
            found[kind]["no price"] += 1
            continue
        found[kind]["compared"] += 1
        found[kind]["nobody bids"] += row["bid"] is None
        if abs(theirs - ours) <= CENT:
            found[kind]["within a cent"] += 1
        elif row["asset"] in later and abs(theirs - later[row["asset"]]) <= CENT:
            found[kind]["first change"] += 1
        else:
            found[kind]["other"] += 1
    return found


def table(found: dict[str, Counter[str]]) -> list[str]:
    columns = ("compared", "nobody bids", "within a cent", "%", "first change", "other", "no price")
    line = "{:<18} {:>9} {:>12} {:>14} {:>6} {:>13} {:>6} {:>9}"
    lines = [line.format("kind", *columns)]
    everything: Counter[str] = sum(found.values(), Counter())
    kinds = [(kind, found.get(kind, Counter())) for kind in (*soccer.KINDS.values(), "match winners")]
    for kind, n in (*kinds, ("all of them", everything)):
        share = f"{100 * n['within a cent'] / n['compared']:.1f}" if n["compared"] else "-"
        lines.append(line.format(kind, *(share if column == "%" else n[column] for column in columns)))
    return lines


def asked(tokens: list[str], at_s: int, ask: History) -> dict[str, int | None]:
    """The price Polymarket has of each token from then, if there is one."""
    with ThreadPoolExecutor(AT_ONCE) as pool:
        return dict(zip(tokens, (point(points, at_s) for points in pool.map(ask, tokens)), strict=True))


def newest_mark(clickhouse: ClickHouseHttp, now_s: float, ask: History) -> int:
    """The last 00:00 or 12:00 UTC that Polymarket has some points for. The oldest one looked at if
    there's none."""
    at_s = int(now_s) // BUCKET_S * BUCKET_S
    for _ in range(MARKS_BACK - 1):
        tokens = [row["asset"] for row in books(clickhouse, at_s, PROBE)]
        if any(price is not None for price in asked(tokens, at_s, ask).values()):
            break
        at_s -= BUCKET_S
    return at_s


def main(argv: list[str] | None = None, ask: History = history) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--at", help="00:00 or 12:00 UTC of a day, as in 2026-12-30T12:00Z")
    parser.add_argument("--each", type=int, default=EACH, help="books of each kind")
    args = parser.parse_args(argv)
    at_s = 0
    if args.at:
        at_s = int(datetime.strptime(args.at, "%Y-%m-%dT%H:%MZ").replace(tzinfo=UTC).timestamp())
        if at_s % BUCKET_S:
            parser.error("Polymarket's points are from 00:00 and 12:00 UTC")
    clickhouse = ClickHouseHttp(
        os.environ.get("CLICKHOUSE_URL", "http://127.0.0.1:8123"),
        os.environ.get("CLICKHOUSE_USER", "pmrt"),
        os.environ.get("CLICKHOUSE_PASSWORD", ""),
    )
    at_s = at_s or newest_mark(clickhouse, time.time(), ask)
    rows = books(clickhouse, at_s, args.each)
    print(f"Soccer books in the store from {datetime.fromtimestamp(at_s, UTC):%Y-%m-%d %H:%M} UTC, and the")
    print(f"price Polymarket's own history has for then: {len(rows)} first outcomes")
    if not rows:
        return 0
    tokens = [row["asset"] for row in rows]
    points = asked(tokens, at_s, ask)
    differ = [
        row["asset"]
        for row in rows
        if row["price"] is not None
        and points[row["asset"]] is not None
        and abs(points[row["asset"]] - row["price"]) > CENT
    ]
    print("\n".join(table(compare(rows, points, first_changes(clickhouse, differ, at_s)))))
    return 0


if __name__ == "__main__":
    sys.exit(main())

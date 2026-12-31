"""Is the price in the store the one in Polymarket's own history?

My first project's forecasts come from that history (its Data API): a point every 12 hours, at 00:00
and 12:00 UTC. The store has every book on the hour, and ``history_price`` makes the same price out of
it (ADR 0034). This takes soccer's books of one of those times from the store, asks Polymarket for the
same tokens, and compares.

    python -m pmrt.prices [--at 2026-12-30T12:00Z]

The Server workflow's ``data`` runs it (infra/vm/data.sh). It prints counts, and no prices.

Polymarket looks at every book once a minute, about 20 seconds into it, and a point is the first look of
its 12 hours. The store has the book on the hour, so the two differ if it changed in between. A price
that isn't the same is looked for in the book's changes around that look: how many seconds away was it
the one Polymarket has?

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
from statistics import median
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
LOOK_S = 20  # when in the minute Polymarket looks (ADR 0034)
AROUND_S = 600  # before and after the mark: how far a book's changes are looked up
NEAR_S = 60  # so far from the look a price may be: a book can change many times a second
DAY_MS = 86_400_000
AT_ONCE, PAUSE_S = 4, 0.8  # five requests a second, like the first project

Row = dict[str, Any]
Changes = list[tuple[float, int]]  # seconds after the mark, and the price from then on
History = Callable[[str], list[dict[str, Any]] | None]


def books(clickhouse: ClickHouseHttp, at_s: int, each: int) -> list[Row]:
    """First outcomes' books at that time, chosen by a hash: always the same ones."""
    text = clickhouse.query(
        "SELECT o.kind AS kind, l.asset_id AS asset, l.bid AS bid, l.ask AS ask, l.history_price AS price "  # noqa: S608
        "FROM (SELECT asset_id, bid, ask, history_price, at, synced FROM pm.liquidity_1h FINAL "
        f"WHERE at = {at_s * 1000}) AS l INNER JOIN pm.soccer_markets AS o ON o.asset_id = l.asset_id "
        f"WHERE l.synced ORDER BY cityHash64(l.asset_id) LIMIT {each} BY kind FORMAT JSONEachRow"
    )
    return [orjson.loads(line) for line in text.splitlines() if line]


def changes(clickhouse: ClickHouseHttp, assets: list[str], at_s: int) -> dict[str, Changes]:
    """The prices each book had around that time, each from how many seconds after it on. The first one is
    from before that: what the book had when it all began."""
    if not assets:
        return {}
    at, since, until = at_s * 1000, (at_s - AROUND_S) * 1000, (at_s + AROUND_S) * 1000
    wanted = ", ".join(f"'{asset}'" for asset in assets)
    rows = f"SELECT asset_id AS asset, ts, seq, bid, ask FROM pm.tob WHERE asset_id IN ({wanted})"  # noqa: S608
    around = f"{rows} AND ts >= {since} AND ts < {until}"
    before = f"{rows} AND ts >= {since - DAY_MS} AND ts < {since} ORDER BY ts DESC, seq DESC LIMIT 1 BY asset"
    text = clickhouse.query(
        f"SELECT asset, (ts - {at}) / 1000 AS seconds, bid, ask "  # noqa: S608 (numbers, and tokens)
        f"FROM ({around} UNION ALL ({before})) ORDER BY asset, ts, seq FORMAT JSONEachRow"
    )
    found: dict[str, Changes] = defaultdict(list)
    for row in (orjson.loads(line) for line in text.splitlines() if line):
        found[row["asset"]].append((row["seconds"], middle(row["bid"], row["ask"])))
    return dict(found)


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


def seconds_away(theirs: int, had: Changes) -> float | None:
    """How far from Polymarket's look the book had that price. None if it didn't, anywhere near."""
    away = []
    for n, (since, price) in enumerate(had):
        if abs(theirs - price) <= CENT:
            until = had[n + 1][0] if n + 1 < len(had) else AROUND_S
            away.append(max(since - LOOK_S, LOOK_S - until, 0))
    return min(away, default=None)


def compare(
    rows: list[Row], points: dict[str, int | None], changed: dict[str, Changes]
) -> tuple[dict[str, Counter[str]], list[float]]:
    """Per kind, how the store's price and Polymarket's compare. And how many seconds from the look the
    book had Polymarket's, for the ones that weren't the same on the hour."""
    found: dict[str, Counter[str]] = defaultdict(Counter)
    seconds = []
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
            continue
        away = seconds_away(theirs, changed.get(row["asset"], []))
        found[kind]["a moment away" if away is not None and away <= NEAR_S else "other"] += 1
        if away is not None:
            seconds.append(away)
    return found, seconds


def table(found: dict[str, Counter[str]]) -> list[str]:
    columns = ("compared", "nobody bids", "within a cent", "%", "a moment away", "other", "no price")
    line = "{:<18} {:>9} {:>12} {:>14} {:>6} {:>14} {:>6} {:>9}"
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
    found, seconds = compare(rows, points, changes(clickhouse, differ, at_s))
    print("\n".join(table(found)))
    if seconds:
        print(f"a moment away: the book had that price {median(seconds):.1f} s from Polymarket's look in the")
        print(f"usual case, {max(seconds):.1f} at most. It looks {LOOK_S} s after the hour, the store on it")
    return 0


if __name__ == "__main__":
    sys.exit(main())

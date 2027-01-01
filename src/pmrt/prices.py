"""Is the price in the store the one in Polymarket's own history?

My first project's forecasts come from that history (its Data API): a point every 12 hours, at 00:00
and 12:00 UTC. The store has every book on the hour, and ``history_price`` makes the same price out of
it (ADR 0034). This takes soccer's books of one of those times from the store, asks Polymarket for the
same tokens, and compares.

    python -m pmrt.prices [--at 2026-12-30T12:00Z]

The Server workflow's ``data`` runs it (infra/vm/data.sh). It prints counts, and no prices.

Polymarket looks at every book once a minute, about 20 seconds into it, and a point is the first look of
its 12 hours. The store has the book on the hour, so the two differ if it changed in between. That's the
usual reason (ADR 0034), and for each price that isn't the same this finds out which one it was:

- **a moment away:** the book had that price within a minute of the look
- **one odd look:** the looks of the minutes before and after are the store's prices
- **an old price:** the book had it once, and Polymarket's hasn't changed since the book left it
- **other:** none of these. The store's book may be the old one then, so it says how long each of the two
  hadn't changed

The points come late: on 2026-12-28 at 20:41 UTC the newest ones were from the day before at 12:00. So
without ``--at`` it goes back until it finds a time that Polymarket has, and takes that one and the two
before it.
"""

from __future__ import annotations

import argparse
import functools
import os
import sys
import time
import urllib.error
from collections import Counter, defaultdict
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from statistics import median
from typing import Any, NamedTuple

import orjson

from pmrt import measure, soccer
from pmrt.normalize.derived import CENT, SCALE
from pmrt.sink.clickhouse import ClickHouseHttp

HISTORY_URL = "https://data-api.polymarket.com/v2/prices-history"
BUCKET_S = 43_200  # 12 hours
MARKS_BACK = 6  # how many of them it goes back at most: three days
MARKS = 3  # how many it compares. Each token's history is asked for once, and has them all
PROBE = 4  # books of each kind that show whether Polymarket has a time yet
EACH = 250  # books of each kind
LOOK_S = 20  # when in the minute Polymarket looks (ADR 0034)
NEAR_S = 60  # so far from the look a price may be: a book can change many times a second
BESIDE_S = 480  # how far the looks before and after may be
AROUND_S = BESIDE_S + 2 * NEAR_S  # how far around the look the book's changes are looked up for that
MINUTE_S, DAY_MS = 60, 86_400_000
AT_ONCE, PAUSE_S = 4, 0.8  # five requests a second, like the first project

Row = dict[str, Any]
Points = list[dict[str, Any]] | None  # what the Data API answers, None if it doesn't
Prices = list[tuple[float, int]]  # when, in seconds after the look's minute began, and the price from then on


REASONS = AWAY, ODD, OLD, OTHER = "a moment away", "one odd look", "an old price", "other"


class Why(NamedTuple):
    """Why a price differs."""

    reason: str
    late_s: float  # how long after the hour Polymarket first looked
    seconds: float = 0  # a moment away: from the look. An old price: how old. Other: how long it was the same
    beside: str = ""  # how many of the looks before and after are the store's price


def books(clickhouse: ClickHouseHttp, at_s: int, each: int) -> list[Row]:
    """First outcomes' books at that time, chosen by a hash: always the same ones."""
    text = clickhouse.query(
        "SELECT o.kind AS kind, l.asset_id AS asset, l.bid AS bid, l.ask AS ask, l.history_price AS price "  # noqa: S608
        "FROM (SELECT asset_id, bid, ask, history_price, at, synced FROM pm.liquidity_1h FINAL "
        f"WHERE at = {at_s * 1000}) AS l INNER JOIN pm.soccer_markets AS o ON o.asset_id = l.asset_id "
        f"WHERE l.synced ORDER BY cityHash64(l.asset_id) LIMIT {each} BY kind FORMAT JSONEachRow"
    )
    return [orjson.loads(line) for line in text.splitlines() if line]


def changes(clickhouse: ClickHouseHttp, asset: str, at_s: int, before_s: int = AROUND_S) -> Prices:
    """The prices a book had around that time. The first one is from before that: what it had when it all
    began."""
    at, since, until = at_s * 1000, (at_s - before_s) * 1000, (at_s + AROUND_S) * 1000
    rows = f"SELECT ts, seq, bid, ask FROM pm.tob WHERE asset_id = '{asset}'"  # noqa: S608 (a token)
    around = f"{rows} AND ts >= {since} AND ts < {until}"
    before = f"{rows} AND ts >= {since - DAY_MS} AND ts < {since} ORDER BY ts DESC, seq DESC LIMIT 1"
    text = clickhouse.query(
        f"SELECT (ts - {at}) / 1000 AS seconds, bid, ask "  # noqa: S608 (numbers, and a token)
        f"FROM ({around} UNION ALL ({before})) ORDER BY ts, seq FORMAT JSONEachRow"
    )
    found = [orjson.loads(line) for line in text.splitlines() if line]
    return [(row["seconds"], middle(row["bid"], row["ask"])) for row in found]


def quiet(clickhouse: ClickHouseHttp, asset: str, at_s: int) -> tuple[float | None, float | None]:
    """How many minutes before that time the store's book had last changed, and after how many it changed
    again. None if it didn't: in the day before, or in the 12 hours after."""
    at = at_s * 1000
    text = clickhouse.query(
        f"SELECT ({at} - maxOrNullIf(ts, ts <= {at})) / 60000 AS since, "  # noqa: S608 (numbers, and a token)
        f"(minOrNullIf(ts, ts > {at}) - {at}) / 60000 AS until FROM pm.tob WHERE asset_id = '{asset}' "
        f"AND ts >= {at - DAY_MS} AND ts < {at + BUCKET_S * 1000} FORMAT JSONEachRow"
    )
    row = orjson.loads(text)
    return row["since"], row["until"]


def middle(bid: int | None, ask: int | None) -> int:
    return ((bid or 0) + (SCALE if ask is None else ask)) // 2


def history(token: str) -> Points:
    """What Polymarket's Data API has of a token, as the first project asks for it."""
    return _ask({"token_id": token, "interval": "max", "bucket_seconds": BUCKET_S})


def minutes(token: str, at_s: int) -> Points:
    """The looks themselves, from 12 hours before that time until 12 hours after."""
    start, end = at_s - BUCKET_S, at_s + BUCKET_S
    return _ask({"token_id": token, "start": start, "end": end, "bucket_seconds": MINUTE_S})


def _ask(params: dict[str, Any]) -> Points:
    time.sleep(PAUSE_S)
    try:
        return measure.http_get_json(HISTORY_URL, params).get("data") or []
    except urllib.error.HTTPError:
        return None


def point(points: Points, at_s: int) -> int | None:
    """The price of the bucket that begins then, in millionths."""
    for found in points or ():
        if found["timestamp"] == at_s and found["resolution_seconds"] == BUCKET_S:
            return round(float(found["price"]) * SCALE)
    return None


def seconds_away(theirs: int, had: Prices, look_s: float = LOOK_S) -> float | None:
    """How far from a look the book had that price. None if it didn't, anywhere near."""
    away = []
    for n, (since, price) in enumerate(had):
        if abs(theirs - price) <= CENT:
            until = had[n + 1][0] if n + 1 < len(had) else AROUND_S
            away.append(max(since - look_s, look_s - until, 0))
    return min(away, default=None)


def same_since(looks: Prices) -> float:
    """Since when Polymarket's price had been the same at the look, in seconds after its minute began."""
    until_then = [(begins, price) for begins, price in looks if begins <= 0]
    since = 0.0
    for begins, price in reversed(until_then):
        if price != until_then[-1][1]:
            break
        since = begins
    return since


def age(theirs: int, had: Prices, since: float) -> float | None:
    """How old Polymarket's price was: the seconds since the book left it. None if Polymarket's has changed
    after that, so that it isn't simply an old one. ``since``: when it last did."""
    left = [
        had[n + 1][0]
        for n, (_, price) in enumerate(had[:-1])
        if abs(theirs - price) <= CENT and had[n + 1][0] <= LOOK_S
    ]
    if left:
        return LOOK_S - left[-1] if since <= left[-1] else None
    # The book didn't have it in the 12 hours before. If it moved in them and Polymarket's price didn't,
    # it's older still. (A few looks are missing, so the first one may be a little later)
    then = [price for begins, price in had if begins <= LOOK_S]
    moved = bool(then) and max(then) - min(then) > CENT
    return LOOK_S - since if moved and since <= -BUCKET_S + 5 * MINUTE_S else None


def explain(clickhouse: ClickHouseHttp, asset: str, theirs: int, points: Points, at_s: int) -> Why:
    """Why Polymarket has another price than the store on the hour. ``points``: its looks (``minutes``)."""
    looks = sorted(
        (found["timestamp"] - at_s, round(float(found["price"]) * SCALE))
        for found in points or ()
        if found["resolution_seconds"] == MINUTE_S
    )
    late = next((begins for begins, _ in looks if begins >= 0), 0)  # there can be none for a while
    looks = [(begins - late, price) for begins, price in looks]
    had = changes(clickhouse, asset, at_s + late)
    away = seconds_away(theirs, had)
    if away is not None and away <= NEAR_S:
        return Why(AWAY, late, away)
    beside = [
        seconds_away(price, had, begins + LOOK_S)
        for begins, price in looks
        if begins and abs(begins) <= BESIDE_S
    ]
    same = sum(away is not None and away <= NEAR_S for away in beside)
    if beside and same >= 0.75 * len(beside):
        return Why(ODD, late)
    since = same_since(looks)
    old = age(theirs, changes(clickhouse, asset, at_s + late, BUCKET_S), since)
    if old is not None:
        return Why(OLD, late, old)
    return Why(OTHER, late, -since, f"{same} of {len(beside)}")


def compare(rows: list[Row], points: dict[str, int | None], whys: dict[str, Why]) -> dict[str, Counter[str]]:
    """Per kind, how many prices are the same, and why the others aren't."""
    found: dict[str, Counter[str]] = defaultdict(Counter)
    for row in rows:
        kind, why = kind_of(row), whys.get(row["asset"])
        if points.get(row["asset"]) is None or row["price"] is None:
            found[kind]["no price"] += 1
            continue
        found[kind]["compared"] += 1
        found[kind]["nobody bids"] += row["bid"] is None
        found[kind][why.reason if why else "within a cent"] += 1
    return found


def kind_of(row: Row) -> str:
    return soccer.KINDS.get(row["kind"], "match winners")


def table(found: dict[str, Counter[str]]) -> list[str]:
    columns = ("compared", "nobody bids", "within a cent", "%", *REASONS, "no price")
    line = "{:<18}" + "".join(f" {{:>{max(len(column), 6)}}}" for column in columns)
    lines = [line.format("kind", *columns)]
    everything: Counter[str] = sum(found.values(), Counter())
    kinds = [(kind, found.get(kind, Counter())) for kind in (*soccer.KINDS.values(), "match winners")]
    for kind, n in (*kinds, ("all of them", everything)):
        share = f"{100 * n['within a cent'] / n['compared']:.1f}" if n["compared"] else "-"
        lines.append(line.format(kind, *(share if column == "%" else n[column] for column in columns)))
    return lines


def notes(clickhouse: ClickHouseHttp, rows: list[Row], whys: dict[str, Why], at_s: int) -> list[str]:
    """How far away, how old and how late they were. And the ones without a reason, one by one."""
    lines = []
    away, old = ([w.seconds for w in whys.values() if w.reason == reason] for reason in (AWAY, OLD))
    if away:
        lines.append(
            f"{AWAY}: {median(away):.1f} s from Polymarket's look in the usual case, {max(away):.1f}"
        )
        lines.append(f"at most. It looks {LOOK_S} s after the hour, and the store has the book on it")
    if old:
        lines.append(f"{OLD}: the book had left it {median(old) / 60:,.0f} minutes before in the usual case,")
        lines.append(f"{max(old) / 60:,.0f} at most, and Polymarket's hadn't changed since")
    late = [why.late_s for why in whys.values() if why.late_s > MINUTE_S]
    if late:
        lines.append(f"{len(late)} of them got their first look later, up to {max(late) / 60:,.0f} minutes")
    others = [row for row in rows if row["asset"] in whys and whys[row["asset"]].reason == OTHER]
    if others:
        lines.append(
            f"{OTHER}, one by one, in minutes: since the store's book had last changed, until it did"
        )
        lines.append(
            "again, and since Polymarket's price had. Then how many of its looks around it are the store's"
        )
    for row in others:
        why = whys[row["asset"]]
        since, until = quiet(clickhouse, row["asset"], int(at_s + why.late_s))
        ours = " ".join("     -" if n is None else f"{n:>6.0f}" for n in (since, until))
        lines.append(f"  {kind_of(row):<18} {ours} {why.seconds / 60:>6.0f}   {why.beside}")
    return lines


def asked(tokens: list[str], at_s: int, ask: Callable[[str], Points]) -> dict[str, int | None]:
    """The price Polymarket has of each token from then, if there is one."""
    with ThreadPoolExecutor(AT_ONCE) as pool:
        return dict(zip(tokens, (point(points, at_s) for points in pool.map(ask, tokens)), strict=True))


def newest_mark(clickhouse: ClickHouseHttp, now_s: float, ask: Callable[[str], Points]) -> int:
    """The last 00:00 or 12:00 UTC that Polymarket has some points for. The oldest one looked at if
    there's none."""
    at_s = int(now_s) // BUCKET_S * BUCKET_S
    for _ in range(MARKS_BACK - 1):
        tokens = [row["asset"] for row in books(clickhouse, at_s, PROBE)]
        if any(price is not None for price in asked(tokens, at_s, ask).values()):
            break
        at_s -= BUCKET_S
    return at_s


def check(
    clickhouse: ClickHouseHttp,
    at_s: int,
    each: int,
    ask: Callable[[str], Points],
    look: Callable[[str, int], Points],
) -> list[str]:
    """What one of those times comes to, in lines."""
    rows = books(clickhouse, at_s, each)
    lines = [
        f"Soccer books in the store from {datetime.fromtimestamp(at_s, UTC):%Y-%m-%d %H:%M} UTC, and the",
        f"price Polymarket's own history has for then: {len(rows)} first outcomes",
    ]
    if not rows:
        return lines
    points = asked([row["asset"] for row in rows], at_s, ask)
    differ = {}
    for row in rows:
        theirs = points[row["asset"]]
        if theirs is not None and row["price"] is not None and abs(theirs - row["price"]) > CENT:
            differ[row["asset"]] = theirs
    with ThreadPoolExecutor(AT_ONCE) as pool:
        seen = pool.map(look, differ, [at_s] * len(differ))
        whys = {
            asset: explain(clickhouse, asset, theirs, looks, at_s)
            for (asset, theirs), looks in zip(differ.items(), seen, strict=True)
        }
    return [*lines, *table(compare(rows, points, whys)), *notes(clickhouse, rows, whys, at_s)]


def main(
    argv: list[str] | None = None,
    ask: Callable[[str], Points] = history,
    look: Callable[[str, int], Points] = minutes,
) -> int:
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
    ask = functools.cache(ask)
    newest = at_s or newest_mark(clickhouse, time.time(), ask)
    for at in range(newest - (0 if at_s else MARKS - 1) * BUCKET_S, newest + 1, BUCKET_S):
        print("\n".join(check(clickhouse, at, args.each, ask, look)))
    return 0


if __name__ == "__main__":
    sys.exit(main())

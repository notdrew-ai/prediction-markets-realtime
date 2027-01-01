"""Did Polymarket's price history stand still for some books when the server's check found prices without a
reason (2026-12-29 and 30, 12:00 UTC)? A book whose price changes many times an hour, and then not once for
hours, and then goes on, stood still. For the books that the check took, or nearly the same ones, and at
every hour of those two days, to have something to compare 12:00 with. Counts only."""

import time
import urllib.error
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

from clickhouse_cityhash.cityhash import CityHash64

from pmrt import measure, prices, soccer

MARKS = [datetime(2026, 12, 29, 12, tzinfo=UTC), datetime(2026, 12, 30, 12, tzinfo=UTC)]
EACH = 250


def utc(when):
    return f"{when:%Y-%m-%dT%H:%M:%SZ}"


def looks(token, at):
    time.sleep(prices.PAUSE_S)
    for attempt in range(4):
        try:
            found = measure.http_get_json(
                prices.HISTORY_URL, {"token_id": token, "start": at - 43_200, "end": at + 43_200, "bucket_seconds": 60}
            ).get("data") or []
            return sorted(((p["timestamp"] - at) // 60, round(float(p["price"]) * 1_000_000)) for p in found if p["resolution_seconds"] == 60)
        except urllib.error.HTTPError as error:
            if error.code != 429:
                return []
            time.sleep(5 * (attempt + 1))
    return []


def listed(mark):
    window = {"end_date_min": utc(mark - soccer.BEHIND), "end_date_max": utc(mark + soccer.AHEAD)}
    found = defaultdict(dict)
    for closed in ("false", "true"):
        for kinds in (soccer.WINNERS, *soccer.KINDS):
            for page in measure.market_pages({"tag_id": soccer.TAG, "sports_market_types": kinds, "closed": closed, **window}):
                for market in page:
                    begun = datetime.fromisoformat(market["startDate"].replace("Z", "+00:00"))
                    over = market.get("closedTime")
                    over = datetime.fromisoformat(over.replace(" ", "T").replace("+00", "+00:00")) if over else None
                    tokens = measure.market_tokens(market)
                    kickoff = datetime.fromisoformat(market["endDate"].replace("Z", "+00:00"))
                    if begun < mark and (over is None or over > mark) and tokens:
                        found[market["sportsMarketType"]][tokens[0]] = round((kickoff - mark).total_seconds() / 60)
    return [
        (kind, t, tokens[t]) for kind, tokens in found.items() for t in sorted(tokens, key=lambda t: CityHash64(t.encode()))[:EACH]
    ]


for mark in MARKS:
    at = int(mark.timestamp())
    rows = listed(mark)
    with ThreadPoolExecutor(prices.AT_ONCE) as pool:
        got = list(pool.map(lambda r: looks(r[1], at), rows))
    by_hour = defaultdict(Counter)
    lengths = []
    for (kind, _, kickoff), series in zip(rows, got, strict=True):
        series = [x for x in series if x[0] < kickoff]  # until the match begins
        if len(series) < 300:
            by_hour["all"]["too few looks"] += 1
            continue
        by_hour["all"]["books"] += 1
        first, last = series[0][0], series[-1][0]
        moved = [b[0] for a, b in zip(series, series[1:]) if a[1] != b[1]]
        for hour in range(-11, 12):
            t = hour * 60
            if not first <= t <= last:
                continue
            by_hour[hour]["books"] += 1
            since = max((m for m in moved if m <= t), default=first)
            until = min((m for m in moved if m > t), default=last)
            length = until - since
            rest = (last - first) - length
            others = sum(m < since or m > until for m in moved)
            expected = others / rest * length if rest > 60 else 0
            for bar in (10, 20, 50, 100):
                by_hour[hour][f"over {bar}"] += expected > bar
            if hour == 0 and expected > 10:
                lengths.append((kind, length, since, until, round(expected), others))
    print(f"== {mark:%Y-%m-%d} 12:00 UTC, {len(rows)} books,", dict(by_hour["all"]))
    print("hour (UTC), books, and how many had been still for so long that over 10, 20, 50 or 100 changes were due:")
    for hour in range(-11, 12):
        n = by_hour[hour]
        print(f"  {(mark + timedelta(hours=hour)):%H:%M} {n['books']:>6} {n['over 10']:>4} {n['over 20']:>4} {n['over 50']:>4} {n['over 100']:>4}")
    print("at 12:00: kind, minutes still, from, until (minutes from 12:00), changes due, changes in the rest of the day")
    for line in sorted(lengths, key=lambda x: -x[4])[:40]:
        print("  ", *line)

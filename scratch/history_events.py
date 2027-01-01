"""Did something happen to Polymarket's price history shortly before the server's check found prices without
a reason (2026-12-30, 12:00 UTC)? At 11:20 UTC every fifth book of the sample had no look, and of the others
13% had moved by over a cent, against 2 or 3% otherwise (run 53024216155). For nearly the same books, minute
by minute, and for the two days before and the one after: how many had a look, how many had moved, and how
many stood still from then on for three hours or more though they change often. Counts and times only."""

import time
import urllib.error
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

from clickhouse_cityhash.cityhash import CityHash64

from pmrt import measure, prices, soccer

MARKS = [datetime(2026, 12, 28, 12, tzinfo=UTC) + timedelta(days=n) for n in range(4)]
EACH = 250
CENT = 10_000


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
                        match = soccer.match_of(market) if hasattr(soccer, "match_of") else market.get("slug", "")[:40]
                        found[market["sportsMarketType"]][tokens[0]] = (round((kickoff - mark).total_seconds() / 60), match)
    return [
        (kind, t, *tokens[t]) for kind, tokens in found.items() for t in sorted(tokens, key=lambda t: CityHash64(t.encode()))[:EACH]
    ]


def clock(mark, minute):
    return f"{mark + timedelta(minutes=minute):%d %H:%M}"


for mark in MARKS:
    at = int(mark.timestamp())
    rows = listed(mark)
    with ThreadPoolExecutor(prices.AT_ONCE) as pool:
        got = list(pool.map(lambda r: looks(r[1], at), rows))
    seen, moved, missing, still = Counter(), Counter(), Counter(), defaultdict(list)
    used = 0
    for (kind, _, kickoff, match), series in zip(rows, got, strict=True):
        series = [x for x in series if x[0] < kickoff]
        if len(series) < 300:
            continue
        used += 1
        first, last = series[0][0], series[-1][0]
        there = {m for m, _ in series}
        for minute in range(first, last + 1):
            missing[minute] += minute not in there
            seen[minute] += minute in there
        for a, b in zip(series, series[1:]):
            moved[b[0]] += abs(a[1] - b[1]) > CENT
        moves = [b[0] for a, b in zip(series, series[1:]) if a[1] != b[1]]
        edges = [first, *moves, last]
        for a, b in zip(edges, edges[1:]):
            length = b - a
            rest = (last - first) - length
            due = (len(moves) - 1) / rest * length if rest > 60 else 0
            if length >= 180 and due > 20 and a != first:
                still[a].append((kind, match, length, b == last, round(due)))
    total = max(seen.values())
    print(f"== {mark:%Y-%m-%d} 12:00 UTC, {len(rows)} books, {used} with enough looks", flush=True)
    print("minutes when most books had no look:", [(clock(mark, m), n, seen[m]) for m, n in missing.most_common(12)])
    share = {m: moved[m] / seen[m] for m in seen if seen[m] > total / 3}
    usual = sorted(share.values())[len(share) // 2]
    print(f"a cent or more from the look before: {100 * usual:.1f}% in the usual minute. The most:",
          [(clock(mark, m), f"{100 * share[m]:.0f}%", seen[m]) for m in sorted(share, key=share.get, reverse=True)[:14]])
    print("books that stood still for 3 hours or more, with over 20 changes due:", sum(map(len, still.values())))
    groups = defaultdict(list)
    for minute, books in still.items():
        groups[minute // 10 * 10] += books
    for begin in sorted(groups, key=lambda m: -len(groups[m]))[:8]:
        books = groups[begin]
        print(f"   from {clock(mark, begin)} on, within ten minutes: {len(books)} of {len({m for _, m, *_ in books})} matches,",
              dict(Counter(k for k, *_ in books)), "minutes:", sorted(n for _, _, n, *_ in books)[:20],
              "to the end:", sum(e for *_, e, _ in books))
    print(flush=True)

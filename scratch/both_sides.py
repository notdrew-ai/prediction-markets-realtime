"""How often is Polymarket's price history out of step with itself? A market's two outcomes are two sides of
one book, so their prices add up to a dollar. Where the history's don't, one of them isn't the book's price.
For the books that the server's price check took on 2026-12-30 at 12:00 UTC, or nearly the same ones, and
with the looks of the minutes around it. Counts and times only, no prices."""

import time
import urllib.error
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime

from clickhouse_cityhash.cityhash import CityHash64

from pmrt import measure, prices, soccer

MARK = datetime(2026, 12, 30, 12, tzinfo=UTC)
AT = int(MARK.timestamp())
EACH = 250


def ask(params):
    time.sleep(prices.PAUSE_S)
    for attempt in range(3):
        try:
            return measure.http_get_json(prices.HISTORY_URL, params).get("data") or []
        except urllib.error.HTTPError as error:
            if error.code != 429:
                return []
            time.sleep(5 * (attempt + 1))
    return []


def look(token):
    coarse = ask({"token_id": token, "interval": "max", "bucket_seconds": prices.BUCKET_S})
    fine = ask({"token_id": token, "start": AT - prices.BUCKET_S, "end": AT + prices.BUCKET_S, "bucket_seconds": 60})
    at = [round(float(p["price"]) * 1_000_000) for p in coarse if p["timestamp"] == AT and p["resolution_seconds"] == prices.BUCKET_S]
    return (at[0] if at else None), {p["timestamp"] - AT: round(float(p["price"]) * 1_000_000) for p in fine if p["resolution_seconds"] == 60}


def utc(when):
    return f"{when:%Y-%m-%dT%H:%M:%SZ}"


window = {"end_date_min": utc(MARK - soccer.BEHIND), "end_date_max": utc(MARK + soccer.AHEAD)}
found = defaultdict(dict)
for closed in ("false", "true"):
    for kinds in (soccer.WINNERS, *soccer.KINDS):
        filters = {"tag_id": soccer.TAG, "sports_market_types": kinds, "closed": closed, **window}
        for page in measure.market_pages(filters):
            for market in page:
                listed = datetime.fromisoformat(market["startDate"].replace("Z", "+00:00"))
                over = market.get("closedTime")
                over = datetime.fromisoformat(over.replace(" ", "T").replace("+00", "+00:00")) if over else None
                tokens = measure.market_tokens(market)
                if listed < MARK and (over is None or over > MARK) and len(tokens) == 2:
                    found[market["sportsMarketType"]][tokens[0]] = tokens[1]
rows = []
for kind, tokens in found.items():
    rows += [(kind, t, tokens[t]) for t in sorted(tokens, key=lambda t: CityHash64(t.encode()))[:EACH]]
print("books:", len(rows), {k: len(v) for k, v in found.items()})
with ThreadPoolExecutor(prices.AT_ONCE) as pool:
    first = list(pool.map(look, [r[1] for r in rows]))
    second = list(pool.map(look, [r[2] for r in rows]))

off = lambda a, b: abs(a + b - 1_000_000) > prices.CENT  # noqa: E731
total, kinds, how = Counter(), Counter(), Counter()
per_minute = defaultdict(Counter)
detail = []
for (kind, _, _), (pa, la), (pb, lb) in zip(rows, first, second, strict=True):
    both = sorted(set(la) & set(lb))
    for ts in both:
        per_minute["all 24 hours"]["looks"] += 1
        per_minute["all 24 hours"]["out of step"] += off(la[ts], lb[ts])
    if pa is None or pb is None:
        total["no point"] += 1
        continue
    total["both have a point"] += 1
    if not off(pa, pb):
        total["add up to a dollar"] += 1
        continue
    total["don't"] += 1
    kinds[kind] += 1
    fa, fb = (next((ts for ts in sorted(x) if ts >= 0), None) for x in (la, lb))
    near = [ts for ts in both if ts and abs(ts) <= 480]
    wrong = sum(off(la[ts], lb[ts]) for ts in near)
    if fa != fb:
        how["their first looks are from different minutes"] += 1
    elif near and wrong >= 0.75 * len(near):
        how["the looks around it don't either"] += 1
        # for how long, and which of the two stood still meanwhile?
        run = [ts for ts in both if ts <= 0]
        since = 0
        for ts in reversed(run):
            if not off(la[ts], lb[ts]):
                break
            since = ts
        until = next((ts for ts in both if ts > 0 and not off(la[ts], lb[ts])), None)
        moved = [len({x[ts] for ts in both if since <= ts <= (until or 43_200)}) for x in (la, lb)]
        detail.append((kind, round(-since / 60), None if until is None else round(until / 60), *moved))
    elif near and wrong <= 0.25 * len(near):
        how["only that look"] += 1
    else:
        how["some of the looks around it"] += 1
print(dict(total), dict(kinds))
print("the ones that don't:", dict(how))
print("kind, minutes out of step before, minutes after, prices the first outcome had meanwhile, and the second:")
for line in sorted(detail, key=str):
    print("  ", *line)
for name, n in per_minute.items():
    print(name, dict(n))

"""Is the 12-hour point of Polymarket's price history the first one-minute look for markets that have
closed since, too? For the books that the server's price check took on 2026-12-30 at 12:00 UTC, or nearly
the same ones. Counts and times only, no prices."""

import time
import urllib.error
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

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
                return error.code
            time.sleep(5 * (attempt + 1))
    return 429


def look(row):
    token = row[0]
    coarse = ask({"token_id": token, "interval": "max", "bucket_seconds": prices.BUCKET_S})
    fine = ask({"token_id": token, "start": AT - 3600, "end": AT + 3600, "bucket_seconds": 60})
    return coarse, fine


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
                if listed < MARK and (over is None or over > MARK) and (tokens := measure.market_tokens(market)):
                    kickoff = datetime.fromisoformat(market["endDate"].replace("Z", "+00:00"))
                    found[market["sportsMarketType"]][tokens[0]] = (closed == "true", (kickoff - MARK).total_seconds() / 3600)
print({k: (len(v), sum(c for c, _ in v.values())) for k, v in found.items()}, "(open then, and closed since)")
rows = []
for kind, tokens in found.items():
    chosen = sorted(tokens, key=lambda t: CityHash64(t.encode()))[:EACH]
    rows += [(t, kind, *tokens[t]) for t in chosen]
with ThreadPoolExecutor(prices.AT_ONCE) as pool:
    got = list(pool.map(look, rows))

errors = Counter()
tally = defaultdict(Counter)
first_minute = defaultdict(Counter)
where = defaultdict(Counter)
moves = defaultdict(Counter)
spikes = Counter()
for (token, kind, closed, hours), (coarse, fine) in zip(rows, got, strict=True):
    if isinstance(coarse, int) or isinstance(fine, int):
        errors[(coarse if isinstance(coarse, int) else 0, fine if isinstance(fine, int) else 0)] += 1
        continue
    group = "closed since" if closed else "still open"
    n = tally[group]
    n["books"] += 1
    looks = dict(sorted((p["timestamp"], round(float(p["price"]), 6)) for p in fine if p["resolution_seconds"] == 60))
    theirs = [round(float(p["price"]), 6) for p in coarse if p["timestamp"] == AT and p["resolution_seconds"] == prices.BUCKET_S]
    after = [ts for ts in looks if ts >= AT]
    before = [ts for ts in looks if ts < AT]
    if not theirs or not after:
        n["no point" if not theirs else "a point, no look within the hour"] += 1
        continue
    first = after[0]
    first_minute[group][(first - AT) // 60] += 1
    same = abs(looks[first] - theirs[0]) < 1e-6
    n["the point is the first look"] += same
    n["... within a cent"] += abs(looks[first] - theirs[0]) <= 0.010001
    if not same:
        near = [round((ts - first) / 60) for ts, p in looks.items() if abs(p - theirs[0]) < 1e-6]
        where[group][min(near, key=abs) if near else "nowhere within an hour"] += 1
        where[group + ", hours to kickoff"][round(hours)] += 1
    if before and len(after) > 1:
        a, b, c = looks[before[-1]], looks[first], looks[after[1]]
        n["over a cent from the look before"] += abs(b - a) > 0.010001
        spikes[(kind, "over a cent from the look before and the one after")] += abs(b - a) > 0.010001 and abs(b - c) > 0.010001
    times = list(looks)
    for x, y in zip(times, times[1:]):
        moves[(y - AT) // 60]["looks"] += 1
        moves[(y - AT) // 60]["moved"] += abs(looks[x] - looks[y]) > 0.010001
print("errors:", dict(errors))
for group, n in tally.items():
    print(group, dict(n), "first look, minutes after:", dict(first_minute[group]))
print("where the point's price is, in minutes from the first look:", {k: dict(v) for k, v in where.items()})
print("a price for one look only:", {f"{k[0]}": v for k, v in spikes.items()})
print("share of looks over a cent from the one before, by minutes from the mark:")
for minute in sorted(moves):
    if -15 <= minute <= 15 or minute % 10 == 0:
        print(f"  {minute:>4} {100 * moves[minute]['moved'] / moves[minute]['looks']:.1f}% of {moves[minute]['looks']}")

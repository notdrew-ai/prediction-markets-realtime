"""How often does Polymarket's price history look at a book, and which look is a 12-hour point?
Counts and times only, no prices."""

import hashlib
import time
import urllib.error
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

from pmrt import measure, prices, soccer

MARK = int(datetime(2026, 12, 30, 12, tzinfo=UTC).timestamp())
HALF = prices.BUCKET_S
EACH = 120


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


def look(token):
    coarse = ask({"token_id": token, "interval": "max", "bucket_seconds": HALF})
    fine = ask({"token_id": token, "start": MARK - HALF, "end": MARK + HALF, "bucket_seconds": 60})
    return coarse, fine


def quantiles(values):
    values = sorted(values)
    if not values:
        return "none"
    return " ".join(f"{name} {values[min(len(values) - 1, int(q * len(values)))]:.1f}" for name, q in
                    (("p1", 0.01), ("p10", 0.1), ("p50", 0.5), ("p90", 0.9), ("p99", 0.99), ("most", 1)))


now = datetime.now(UTC)
filters = {
    "tag_id": soccer.TAG,
    "sports_market_types": [soccer.WINNERS, *soccer.KINDS],
    "end_date_min": f"{now:%Y-%m-%dT%H:%M:%SZ}",
    "end_date_max": f"{now + timedelta(days=6):%Y-%m-%dT%H:%M:%SZ}",
}
found = defaultdict(list)
for page in measure.market_pages(filters):
    for market in page:
        listed = datetime.fromisoformat(market["startDate"]).timestamp()
        if listed < MARK - HALF and (tokens := measure.market_tokens(market)):
            found[market["sportsMarketType"]].append(tokens[0])
print("asked at", f"{now:%Y-%m-%d %H:%M} UTC;", {k: len(v) for k, v in found.items()})
tokens = []
for kind in found:
    tokens += sorted(found[kind], key=lambda t: hashlib.sha256(t.encode()).hexdigest())[:EACH]
with ThreadPoolExecutor(prices.AT_ONCE) as pool:
    got = list(pool.map(look, tokens))

errors, widths, tally = Counter(), Counter(), Counter()
first_minutes, spacing, per_token, stood = [], [], [], []
minute_of_hour, seconds = Counter(), Counter()
newest = 0
repeats = pairs = 0
for coarse, fine in got:
    if isinstance(coarse, int) or isinstance(fine, int):
        errors[(coarse if isinstance(coarse, int) else 0, fine if isinstance(fine, int) else 0)] += 1
        continue
    for p in fine:
        widths[p["resolution_seconds"]] += 1
    looks = sorted((p["timestamp"], round(float(p["price"]), 6)) for p in fine if p["resolution_seconds"] == 60)
    if looks:
        newest = max(newest, looks[-1][0])
    for ts, _ in looks:
        minute_of_hour[ts // 60 % 10] += 1
        seconds[ts % 60] += 1
    pairs += max(0, len(looks) - 1)
    repeats += sum(a[1] == b[1] for a, b in zip(looks, looks[1:]))
    spacing += [(b[0] - a[0]) / 60 for a, b in zip(looks, looks[1:])]
    after = [x for x in looks if x[0] >= MARK]
    before = [x for x in looks if x[0] < MARK]
    per_token.append(len(after))
    theirs = [round(float(p["price"]), 6) for p in coarse if p["timestamp"] == MARK and p["resolution_seconds"] == HALF]
    tally["tokens"] += 1
    tally["a 12-hour point" if theirs else "no 12-hour point"] += 1
    if not theirs:
        tally["no 12-hour point and no look in those 12 hours" if not after else "no 12-hour point, but looks"] += 1
        continue
    if not after:
        tally["a 12-hour point without a look in those 12 hours"] += 1
        continue
    first = after[0]
    first_minutes.append((first[0] - MARK) / 60)
    tally["the 12-hour point is the first look (same price)"] += abs(first[1] - theirs[0]) < 1e-6
    tally["... within a cent"] += abs(first[1] - theirs[0]) <= 0.010001
    tally["the last look has that price"] += abs(after[-1][1] - theirs[0]) < 1e-6
    if before:
        same = abs(before[-1][1] - theirs[0]) <= 0.010001
        tally["with a look in the 12 hours before"] += 1
        tally["... and the 12-hour point is within a cent of the last one before the mark"] += same
        if not same:
            stood.append((first[0] - MARK) / 60)
print("errors (12-hour, 60 s):", dict(errors), " widths:", dict(widths))
for name, n in tally.items():
    print(f"{n:>7}  {name}")
print("looks per token in the 12 hours:", quantiles(per_token))
print("minutes from the mark to the first look:", quantiles(first_minutes))
print("  and where the point isn't the price before the mark:", quantiles(stood))
print("minutes between two looks:", quantiles(spacing))
print("most common:", Counter(round(s) for s in spacing).most_common(12))
print(f"two looks in a row with the same price: {repeats} of {pairs}")
print("minute of the looks, modulo 10:", sorted(minute_of_hour.items()))
print("seconds of the looks:", seconds.most_common(3))
print("the newest look:", datetime.fromtimestamp(newest, UTC).isoformat() if newest else "none")

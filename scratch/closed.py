"""Which markets closed on a day with $1,000 or more traded, and how fast they lived. Counts only."""

import json
import re
import statistics as st
import sys
import time
from collections import Counter
from datetime import UTC, datetime, timedelta

from pmrt import measure

URL = f"{measure.GAMMA_URL}{measure.MARKETS_PATH}"
DAY = datetime(2026, 12, 27, tzinfo=UTC)


def at(text):
    try:
        d = datetime.fromisoformat((text or "").replace("Z", "+00:00").replace(" ", "T"))
        return d if d.tzinfo else d.replace(tzinfo=UTC)
    except ValueError:
        return None


def pages(limit_pages=200, stop=None, **params):
    cursor, rows, n = None, [], 0
    began = time.monotonic()
    while n < limit_pages:
        body = measure.http_get_json(URL, {"limit": 100, **params, **({"after_cursor": cursor} if cursor else {})})
        got = body.get("markets") or []
        rows += got
        n += 1
        cursor = body.get("next_cursor")
        if not cursor or not got or (stop and stop(got)):
            break
        time.sleep(0.15)
    return rows, n, round(time.monotonic() - began)


# 2. Everything that closed on that day
def before(got):
    good = [at(m.get("closedTime")) for m in got]
    good = [g for g in good if g]
    return good and max(good) < DAY

rows, n, s = pages(limit_pages=300, stop=before, closed="true", volume_num_min=1000, order="closedTime", ascending="false")
print("ordered:", len(rows), "rows", n, "pages", s, "s")
closed = {m["conditionId"]: m for m in rows if at(m.get("closedTime")) and DAY <= at(m["closedTime"]) < DAY + timedelta(days=1)}
print("closed that day with $1,000:", len(closed), "with tokens", sum(len(measure.market_tokens(m)) > 0 for m in closed.values()))
both = closed


def pattern(slug):
    return re.sub(r"\d+", "N", re.sub(r"-\d{4}-\d{2}-\d{2}.*|-\d{9,}.*", "", slug or ""))


def hours(m, a, b):
    x, y = at(m.get(a)), at(m.get(b))
    return (y - x).total_seconds() / 3600 if x and y else None


def q(values):
    v = sorted(x for x in values if x is not None)
    return [round(v[min(len(v) - 1, int(len(v) * p))], 2) for p in (0, 0.05, 0.25, 0.5, 0.75, 0.95, 0.9999)] if v else []


print("fields", sorted(k for k in next(iter(both.values())) if "ime" in k or "ate" in k or "olume" in k)[:60])
print("hours from startDate to closed", q(hours(m, "startDate", "closedTime") for m in both.values()))
print("hours from createdAt to closed", q(hours(m, "createdAt", "closedTime") for m in both.values()))
print("hours from endDate to closed", q(hours(m, "endDate", "closedTime") for m in both.values()))
print("volume", q(float(m.get("volumeNum") or 0) for m in both.values()))
print("patterns", Counter(pattern(m.get("slug")) for m in both.values()).most_common(25))
print("kinds", Counter(m.get("sportsMarketType") for m in both.values()).most_common(15))
print("order book", Counter(m.get("enableOrderBook") for m in both.values()))



# 3. For a sample: when it passed $1,000, from its trades, against when it closed
import random

TRADES = "https://data-api.polymarket.com/v2/trades"


def trades(condition):
    out, cursor = [], None
    for _ in range(40):
        body = measure.http_get_json(TRADES, {"condition": condition, "limit": 500, **({"cursor": cursor} if cursor else {})})
        got = body.get("data") or []
        out += got
        page = body.get("pagination") or {}
        cursor = page.get("next_cursor") or page.get("cursor")
        if not got or not cursor or not page.get("has_more", True):
            break
        time.sleep(0.1)
    return out, sorted(page)


def when(t):
    v = t.get("timestamp")
    if isinstance(v, (int, float)):
        return v / 1000 if v > 1e11 else v
    return at(v).timestamp()


random.seed(1)
sample = random.sample(sorted(both), 150)
left, by_size, by_usd, failed = [], [], [], 0
updown, other = [], []
for condition in sample:
    m = both[condition]
    try:
        got, page = trades(condition)
    except Exception as exc:
        failed += 1
        if failed <= 2:
            print("trades refused:", repr(exc)[:300])
        continue
    if condition == sample[0]:
        print("a trade has", sorted(got[0]) if got else None, "pagination", page)
    got.sort(key=when)
    total, size, passed = 0.0, 0.0, None
    volume = float(m["volumeNum"])
    for t in got:
        total += float(t["size"]) * float(t["price"])
        size += float(t["size"])
    by_usd.append(total / volume)
    by_size.append(size / volume)
    run = 0.0
    for t in got:  # scaled to what Gamma calls volume
        run += float(t["size"]) * float(t["price"]) * volume / total
        if run >= 1000:
            passed = when(t)
            break
    if passed:
        minutes = (at(m["closedTime"]).timestamp() - passed) / 60
        left.append(minutes)
        (updown if "updown" in m["slug"] else other).append(minutes)
print("sampled", len(sample), "failed", failed)
print("their trades in dollars, as a share of volumeNum", q(by_usd))
print("their trades in shares, as a share of volumeNum", q(by_size))
print("minutes from passing $1,000 to closed", q(left), "under 6:", sum(x < 6 for x in left), "of", len(left))
print("up or down", q(updown), "under 6:", sum(x < 6 for x in updown), "of", len(updown))
print("others", q(other), "under 6:", sum(x < 6 for x in other), "of", len(other))

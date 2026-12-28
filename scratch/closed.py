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


# 1. Can the keyset listing be ordered by when a market closed?
for order in ("closedTime", "closed_time"):
    try:
        rows, n, s = pages(limit_pages=2, closed="true", volume_num_min=1000, order=order, ascending="false")
        times = [m.get("closedTime") for m in rows]
        good = [at(t) for t in times if at(t)]
        print(order, "rows", len(rows), "first", times[:2], "last", times[-1:], "descending", all(a >= b for a, b in zip(good, good[1:])))
    except Exception as exc:
        print(order, "refused:", repr(exc)[:300])

# 2. Everything that closed on that day
def before(got):
    good = [at(m.get("closedTime")) for m in got]
    good = [g for g in good if g]
    return good and max(good) < DAY

rows, n, s = pages(limit_pages=300, stop=before, closed="true", volume_num_min=1000, order="closedTime", ascending="false")
print("ordered:", len(rows), "rows", n, "pages", s, "s")
closed = {m["conditionId"]: m for m in rows if at(m.get("closedTime")) and DAY <= at(m["closedTime"]) < DAY + timedelta(days=1)}
print("closed that day with $1,000:", len(closed), "with tokens", sum(len(measure.market_tokens(m)) > 0 for m in closed.values()))
rows2, n, s = pages(limit_pages=300, closed="true", volume_num_min=1000, end_date_min="2026-12-24T00:00:00Z", end_date_max="2026-12-31T00:00:00Z")
by_end = {m["conditionId"]: m for m in rows2 if at(m.get("closedTime")) and DAY <= at(m["closedTime"]) < DAY + timedelta(days=1)}
print("by their end instead:", len(rows2), "rows", n, "pages", s, "s;", len(by_end), "closed that day; only in the first", len(closed.keys() - by_end.keys()), "only here", len(by_end.keys() - closed.keys()))
both = {**closed, **by_end}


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
def trades(condition):
    out, offset = [], 0
    while offset < 3000:
        got = measure.http_get_json("https://data-api.polymarket.com/trades", {"market": condition, "limit": 500, "offset": offset})
        out += got
        if len(got) < 500:
            break
        offset += 500
        time.sleep(0.1)
    return out


import random

random.seed(1)
sample = random.sample(sorted(both), 60)
left, wrong, failed = [], [], 0
for condition in sample:
    m = both[condition]
    try:
        got = sorted(trades(condition), key=lambda t: t["timestamp"])
    except Exception as exc:
        failed += 1
        if failed == 1:
            print("trades refused:", repr(exc)[:300])
        continue
    total, passed = 0.0, None
    for t in got:
        total += float(t["size"]) * float(t["price"])
        if passed is None and total >= 1000:
            passed = t["timestamp"]
    wrong.append(total / float(m["volumeNum"]))
    if passed:
        left.append((at(m["closedTime"]).timestamp() - passed) / 60)
print("sampled", len(sample), "failed", failed, "their trades as a share of volumeNum", q(wrong))
print("minutes from passing $1,000 to closed", q(left), "under 6:", sum(x < 6 for x in left), "of", len(left))

"""What Gamma lists of soccer's totals, spreads, team totals and first-half totals. Counts only."""

import json
import re
import statistics as st
import sys
import time
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta

from pmrt import measure

KINDS = ["totals", "spreads", "soccer_team_totals", "first_half_totals"]
MATCH = re.compile(r"^(.+?-\d{4}-\d{2}-\d{2})")
URL = f"{measure.GAMMA_URL}{measure.MARKETS_PATH}"
now = datetime.now(UTC)


def iso(when):
    return when.strftime("%Y-%m-%dT%H:%M:%SZ")


def at(text):
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00").replace(" ", "T"))
    except (AttributeError, ValueError):
        return None


def aware(d):
    return d.replace(tzinfo=UTC) if d is not None and d.tzinfo is None else d


def pages(limit_pages=400, **filters):
    cursor, n, rows, began = None, 0, [], time.monotonic()
    while n < limit_pages:
        params = {"limit": 100, **filters, **({"after_cursor": cursor} if cursor else {})}
        body = measure.http_get_json(URL, params)
        got = body.get("markets") or []
        rows += got
        n += 1
        cursor = body.get("next_cursor")
        if not cursor or not got:
            break
        time.sleep(0.2)
    return rows, n, round(time.monotonic() - began, 1)


def q(values, *qs):
    v = sorted(values)
    return [round(v[min(len(v) - 1, int(len(v) * x))], 2) for x in qs] if v else []


def match_of(m):
    found = MATCH.match(m.get("slug") or "")
    return found[1] if found else None


def report(name, rows, n, seconds):
    print(f"\n== {name}: {len(rows)} markets, {n} pages, {seconds} s")
    if not rows:
        return
    print("kinds", dict(Counter(m.get("sportsMarketType") for m in rows).most_common()))
    print("matches", len({match_of(m) for m in rows}), "without a match in the slug", sum(match_of(m) is None for m in rows))
    print("markets per match, quartiles and most", q(Counter(map(match_of, rows)).values(), 0.25, 0.5, 0.75, 0.9999))
    print("tokens", Counter(len(measure.market_tokens(m)) for m in rows))
    print("traded $1,000", sum(float(m.get("volumeNum") or 0) >= 1000 for m in rows), "nothing", sum(float(m.get("volumeNum") or 0) == 0 for m in rows))
    ends = [(aware(at(m.get("endDate"))) - now).total_seconds() / 3600 for m in rows if at(m.get("endDate"))]
    print("hours until the end, least, quartiles, most", q(ends, 0, 0.25, 0.5, 0.75, 0.9999), "no end", len(rows) - len(ends))
    lead = [
        (aware(at(m.get("endDate"))) - aware(at(m.get("startDate")))).total_seconds() / 3600
        for m in rows
        if at(m.get("endDate")) and at(m.get("startDate"))
    ]
    print("hours from startDate to the end: p5, quartiles, p95", q(lead, 0.05, 0.25, 0.5, 0.75, 0.95), "no start", sum(not at(m.get("startDate")) for m in rows))
    same = [aware(at(m.get("endDate"))) == aware(at(m.get("gameStartTime"))) for m in rows if at(m.get("gameStartTime"))]
    print("endDate is gameStartTime", sum(same), "of", len(same))
    print("first outcomes", Counter((json.loads(m.get("outcomes") or "[]") or [None])[0] if m.get("sportsMarketType") != "spreads" else "(a team)" for m in rows).most_common(6))


print("now", iso(now))
rows, n, s = pages(closed="false", tag_id=100350, sports_market_types=KINDS, end_date_min=iso(now - timedelta(hours=6)), end_date_max=iso(now + timedelta(days=8)))
report("the four kinds, 6 h ago to 8 days ahead", rows, n, s)
four = rows
print("all of the asked kinds?", all(m.get("sportsMarketType") in KINDS for m in rows))
by_day = Counter(int(((aware(at(m["endDate"])) - now).total_seconds() / 86400) // 1) for m in rows if at(m.get("endDate")))
print("by days ahead", dict(sorted(by_day.items())))
print("matches by days ahead", dict(sorted(Counter(int(((aware(at(e)) - now).total_seconds() / 86400) // 1) for e in {match_of(m): m["endDate"] for m in rows if at(m.get("endDate"))}.values()).items())))
one = dict(rows[0]) if rows else {}
print("a market's fields", sorted(one))
for kind in KINDS:
    ex = next((m for m in rows if m.get("sportsMarketType") == kind), None)
    if ex:
        print("example", kind, {k: ex.get(k) for k in ("question", "slug", "outcomes", "startDate", "endDate", "gameStartTime", "volumeNum", "line", "bestBid", "bestAsk", "createdAt", "acceptingOrders", "umaResolutionStatus", "resolutionStatus")}, "event", (ex.get("events") or [{}])[0].get("slug"))

rows, n, s = pages(closed="false", tag_id=100350, sports_market_types=KINDS, limit_pages=60)
old = [m for m in rows if at(m.get("endDate")) and aware(at(m["endDate"])) < now - timedelta(hours=6)]
print(f"\n== without a window: {len(rows)} markets on {n} pages, {len(old)} ended more than 6 h ago; oldest", min((m["endDate"] for m in old), default=None))
print("the old ones by how many days ago", q([(now - aware(at(m["endDate"]))).total_seconds() / 86400 for m in old], 0, 0.25, 0.5, 0.75, 0.9999))

rows, n, s = pages(closed="false", tag_id=100350, sports_market_types="moneyline")
report("match winners, every open one", rows, n, s)
print("Yes/No", sum(json.loads(m.get("outcomes") or "[]") == ["Yes", "No"] for m in rows), "draws", sum("draw" in (m.get("question") or "").lower() for m in rows))

# When they close, of what ended in the last three days
rows, n, s = pages(closed="true", tag_id=100350, sports_market_types=KINDS, end_date_min=iso(now - timedelta(days=3)), end_date_max=iso(now - timedelta(hours=8)))
report("the four kinds, closed, ended 8 h to 3 days ago", rows, n, s)
late = [(aware(at(m.get("closedTime"))) - aware(at(m["endDate"]))).total_seconds() / 3600 for m in rows if at(m.get("closedTime")) and at(m.get("endDate"))]
print("hours from kickoff to closed: least, p1, p5, median, p95, p99, most", q(late, 0, 0.01, 0.05, 0.5, 0.95, 0.99, 0.9999))
rows2, n, s = pages(closed="false", tag_id=100350, sports_market_types=KINDS, end_date_min=iso(now - timedelta(days=30)), end_date_max=iso(now - timedelta(hours=6)))
print(f"still open, though they ended 6 h to 30 days ago: {len(rows2)} of {len({match_of(m) for m in rows2})} matches, hours ago", q([(now - aware(at(m["endDate"]))).total_seconds() / 3600 for m in rows2], 0, 0.5, 0.9999))

# How big a normal week is: everything of the four kinds that ended in the week of December 7 to 14
rows, n, s = pages(tag_id=100350, sports_market_types=KINDS, closed="true", end_date_min="2026-12-08T00:00:00Z", end_date_max="2026-12-16T06:00:00Z")
report("the four kinds, closed, a mid-December window of 8.25 days", rows, n, s)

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



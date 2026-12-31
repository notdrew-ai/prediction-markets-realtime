"""The price history looks at every book once a minute, at about second 21. Does the store's book have the
same price then? If not, how far away in time did it? Counts and times only."""
import bisect
import os
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime

import orjson

from pmrt import measure, prices, soccer
from pmrt.sink.clickhouse import ClickHouseHttp

EACH = 200
ch = ClickHouseHttp("http://127.0.0.1:8123", os.environ["CLICKHOUSE_USER"], os.environ["CLICKHOUSE_PASSWORD"])


def rows(sql):
    return [orjson.loads(line) for line in ch.query(sql + " FORMAT JSONEachRow").splitlines() if line]


chosen = rows(
    "SELECT kind, asset_id AS asset, market FROM pm.soccer_markets "
    "WHERE asset_id IN (SELECT asset_id FROM pm.tob) AND end_ts > toUnixTimestamp64Milli(now64(3)) "
    f"ORDER BY cityHash64(asset_id) LIMIT {EACH} BY kind"
)
print("books:", dict(Counter(r["kind"] for r in chosen)))
wanted = ", ".join(f"'{r['asset']}'" for r in chosen)
books = defaultdict(list)
for r in rows(f"SELECT asset_id AS asset, ts, bid, ask FROM pm.tob WHERE asset_id IN ({wanted}) ORDER BY asset_id, ts, seq"):
    books[r["asset"]].append((r["ts"], r["bid"], r["ask"]))
first, last = rows("SELECT min(ts) AS a, max(ts) AS b FROM pm.tob WHERE _inserted > now() - 86400 AND ts > toUnixTimestamp64Milli(now64(3)) - 7200000")[0].values()
now = time.time()
begin, stop = max(int(now) - 2700 + 420, 0) // 60 * 60, int(now - 420) // 60 * 60
print(f"looks from {datetime.fromtimestamp(begin, UTC):%H:%M} to {datetime.fromtimestamp(stop, UTC):%H:%M} UTC")


def looks(row):
    time.sleep(prices.PAUSE_S)
    for _ in range(3):
        try:
            points = measure.http_get_json(prices.HISTORY_URL, {"token_id": row["asset"], "start": begin, "end": stop, "bucket_seconds": 60}).get("data") or []
            return [(p["timestamp"], round(float(p["price"]) * 1_000_000)) for p in points if p["resolution_seconds"] == 60]
        except Exception as exc:
            error = type(exc).__name__
            time.sleep(5)
    print("no answer:", error)
    return []


with ThreadPoolExecutor(prices.AT_ONCE) as pool:
    got = list(pool.map(looks, chosen))

CENT = prices.CENT
at_second = defaultdict(Counter)
off = Counter()
why = defaultdict(Counter)
total = Counter()
best_second = Counter()
examples = []
for row, points in zip(chosen, got, strict=True):
    book = books[row["asset"]]
    times = [b[0] for b in book]
    mids = [prices.middle(b[1], b[2]) for b in book]
    before = None
    for ts, theirs in points:
        def ours(ms):
            i = bisect.bisect_right(times, ms) - 1
            return (mids[i], book[i]) if i >= 0 else (None, None)
        price, state = ours(ts * 1000 + 21_000)
        if price is None:
            total["no book yet"] += 1
            before = theirs
            continue
        total["looks"] += 1
        why[row["kind"]]["looks"] += 1
        for second in (0, 10, 15, 18, 20, 21, 22, 24, 30, 45, 59):
            p, _ = ours(ts * 1000 + second * 1000)
            at_second[second]["within a cent"] += p is not None and abs(p - theirs) <= CENT
            at_second[second]["exactly"] += p is not None and abs(p - theirs) <= 1
        if abs(price - theirs) <= CENT:
            why[row["kind"]]["within a cent at :21"] += 1
            before = theirs
            continue
        # how far from :21 did the book have that price?
        near = None
        for i, m in enumerate(mids):
            if abs(m - theirs) <= CENT:
                a, b = times[i], times[i + 1] if i + 1 < len(times) else 1 << 62
                look = ts * 1000 + 21_000
                gap = 0 if a <= look < b else (a - look if a > look else b - look)
                if near is None or abs(gap) < abs(near):
                    near = gap
        bucket = ("never" if near is None else "within 1 s" if abs(near) <= 1000 else "within 5 s" if abs(near) <= 5000 else
                  "within 40 s" if abs(near) <= 40_000 else "within 2 min" if abs(near) <= 120_000 else "within 10 min" if abs(near) <= 600_000 else "over 10 min")
        side = "" if near is None else (" before" if near < 0 else " after")
        off[bucket + side] += 1
        why[row["kind"]][bucket] += 1
        if bucket in ("never", "over 10 min", "within 10 min", "within 2 min"):
            bid, ask = state[1], state[2]
            total["odd: " + ("both sides empty" if bid is None and ask is None else "nobody bids" if bid is None else "nobody asks" if ask is None else "both sides")] += 1
            total["odd: theirs is the same as a minute before"] += before is not None and abs(before - theirs) <= 1
            examples.append((row["asset"], ts))
        before = theirs
print(dict(total))
for second, n in sorted(at_second.items()):
    print(f"our book at second {second:>2}: within a cent {n['within a cent']}, exactly {n['exactly']}, of {total['looks']}")
print("where the price at :21 isn't theirs, when the book had it:", dict(off.most_common()))
for kind, n in why.items():
    print(kind, dict(n))
runs = Counter(asset for asset, _ in examples)
print("odd looks:", len(examples), "of", len(runs), "books; most on one:", [n for _, n in runs.most_common(12)])

"""Is the Data API's price the middle of the best bid and ask, with an empty side as 0 or $1? Counts only."""

import json
import random
import time
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

from kinds_lib import KINDS, aware, at, iso, match_of, pages
from pmrt import measure

CLOB, DATA = "https://clob.polymarket.com", "https://data-api.polymarket.com/v2/prices-history"
now = datetime.now(UTC)
rng = random.Random(7)


def post(url, body):
    req = urllib.request.Request(url, data=json.dumps(body).encode(), headers={"User-Agent": measure.USER_AGENT, "Content-Type": "application/json", "Accept": "application/json"})
    for attempt in range(4):
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.load(r)
        except (urllib.error.URLError, TimeoutError) as exc:
            print("retry", exc)
            time.sleep(2**attempt)
    raise SystemExit("no answer")


def books(tokens):
    out = {}
    for i in range(0, len(tokens), 200):
        for b in post(f"{CLOB}/books", [{"token_id": t} for t in tokens[i : i + 200]]):
            out[b["asset_id"]] = b
        time.sleep(0.2)
    return out


def top(b):
    bids = [float(x["price"]) for x in b.get("bids") or [] if float(x["size"]) > 0]
    asks = [float(x["price"]) for x in b.get("asks") or [] if float(x["size"]) > 0]
    return (max(bids) if bids else None), (min(asks) if asks else None)


def middle(bid, ask):
    return ((bid or 0.0) + (1.0 if ask is None else ask)) / 2


def history(token):
    try:
        body = measure.http_get_json(DATA, {"token_id": token, "interval": "max", "bucket_seconds": 43200}, attempts=3)
    except urllib.error.HTTPError as exc:
        return exc.code
    return body.get("data") or []


# closed=any, by id: does it give both the open and the closed ones?
openm, _, _ = pages(1, closed="false", tag_id=100350, sports_market_types=KINDS, end_date_min=iso(now), end_date_max=iso(now + timedelta(days=3)))
closedm, _, _ = pages(1, closed="true", tag_id=100350, sports_market_types=KINDS, end_date_min=iso(now - timedelta(days=2)), end_date_max=iso(now - timedelta(hours=10)))
ids = [m["id"] for m in openm[:40]] + [m["id"] for m in closedm[:40]]
body = measure.http_get_json(f"{measure.GAMMA_URL}{measure.MARKETS_PATH}", {"id": ids, "closed": "any", "limit": 100})
print("closed=any by id:", len(ids), "asked,", Counter(str(m.get("closed")) for m in body["markets"]))
body = measure.http_get_json(f"{measure.GAMMA_URL}{measure.MARKETS_PATH}", {"id": ids, "closed": "true", "limit": 100})
print("closed=true by id:", Counter(str(m.get("closed")) for m in body["markets"]))
print("a closed one's volume and status", {k: closedm[0].get(k) for k in ("volumeNum", "umaResolutionStatus", "resolutionStatus", "closedTime", "endDate", "startDate")})

four, _, _ = pages(closed="false", tag_id=100350, sports_market_types=KINDS, end_date_min=iso(now), end_date_max=iso(now + timedelta(days=8)))
wins, _, _ = pages(closed="false", tag_id=100350, sports_market_types="moneyline", end_date_min=iso(now), end_date_max=iso(now + timedelta(days=8)))
other, _, _ = pages(8, closed="false", volume_num_min=1000)
every, n, s = pages(400, closed="false", tag_id=100350, end_date_min=iso(now - timedelta(hours=6)), end_date_max=iso(now + timedelta(days=8)))
print("all of soccer in the window", len(every), "markets", n, "pages", s, "s", Counter(m.get("sportsMarketType") for m in every).most_common(40))
rest = [m for m in every if m.get("sportsMarketType") not in (*KINDS, "moneyline")]
groups = {"soccer, other kinds": rest, "four": four, "match winner": wins, "others, traded $1,000": [m for m in other if m.get("sportsMarketType") is None]}
first = {}
for name, rows in groups.items():
    for m in rows:
        t = measure.market_tokens(m)
        if t:
            first[t[0]] = (name, m)
have = books(list(first))
print("books", len(have), "of", len(first))
shape = Counter()
for t, b in have.items():
    bid, ask = top(b)
    shape[first[t][0], "both" if bid is not None and ask is not None else "no bid" if ask is not None else "no ask" if bid is not None else "empty"] += 1
print("shapes", dict(shape))

mark = now.replace(minute=0, second=0, microsecond=0)
mark = mark.replace(hour=0) if mark.hour >= 12 else mark.replace(hour=12) - timedelta(days=1)  # the last bucket that is over
print("the 12-hour mark", mark)
still = defaultdict(list)
for t, b in have.items():
    changed = datetime.fromtimestamp(int(b["timestamp"]) / 1000, UTC)
    bid, ask = top(b)
    s = "both, up to 10 cents" if bid is not None and ask is not None and ask - bid <= 0.1000001 else "both, wider" if bid is not None and ask is not None else "no bid" if ask is not None else "no ask" if bid is not None else "empty"
    if changed < mark:
        still[first[t][0], s].append(t)
print("books that haven't changed since the mark", {k: len(v) for k, v in still.items()})
sample = [(k, t) for k, v in still.items() for t in rng.sample(v, min(60, len(v)))]
with ThreadPoolExecutor(4) as pool:
    got = list(pool.map(lambda kt: history(kt[1]), sample))
after = books([t for _, t in sample])
for want in ("empty", "no bid", "both, wider"):
    for (k, t), h in zip(sample, got):
        if k[1] == want and isinstance(h, list) and h:
            print("a history,", k, "bid and ask now", top(have[t]), [(p["timestamp"], p["price"], p.get("resolution_seconds")) for p in h[-4:]])
            break
empties = [t for t, b in have.items() if top(b) == (None, None)]
print("empty books", len(empties), Counter(first[t][0] for t in empties))
said = Counter()
for t in empties[:80]:
    h = history(t)
    said["http %s" % h if isinstance(h, int) else "no history" if not h else "latest %s" % h[-1]["price"]] += 1
print("what the Data API says of them", said.most_common(12))
res, off, latest_res = defaultdict(Counter), defaultdict(list), defaultdict(Counter)
for (k, t), h in zip(sample, got):
    bid, ask = top(have[t])
    if top(after.get(t, {})) != (bid, ask) or have[t]["timestamp"] != after[t]["timestamp"]:
        res[k]["changed meanwhile"] += 1
        continue
    if isinstance(h, int):
        res[k][f"http {h}"] += 1
        continue
    if not h:
        res[k]["no history"] += 1
        continue
    pts = {int(p["timestamp"]) if not isinstance(p["timestamp"], str) else int(datetime.fromisoformat(p["timestamp"].replace("Z", "+00:00")).timestamp()): (float(p["price"]), int(p.get("resolution_seconds") or 0)) for p in h}
    p = pts.get(int(mark.timestamp()))
    mid = middle(bid, ask)
    if p is None or p[1] != 43200:
        res[k]["no point at the mark"] += 1
    else:
        d = abs(p[0] - mid)
        res[k]["same" if d < 0.0001 else "within half a cent" if d <= 0.00501 else "within a cent" if d <= 0.01001 else "off"] += 1
        if d > 0.00501:
            off[k].append((round(p[0], 4), bid, ask))
    last = [v[0] for ts, v in sorted(pts.items()) if v[1] == 0]
    if last:
        latest_res[k]["same" if abs(last[-1] - mid) < 0.0001 else "within a cent" if abs(last[-1] - mid) <= 0.01001 else "off"] += 1
print("\nthe point at the mark against the middle of a book that hasn't changed since:")
for k in sorted(res):
    print(k, dict(res[k]), "latest:", dict(latest_res[k]), "off:", off[k][:12])

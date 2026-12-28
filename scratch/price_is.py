"""What is the price in Polymarket's history (Data API v2)? This compares the newest point of a
token's history with its order book at the same moment: the middle of the best bid and the best
ask, with an empty side counted as 0 or $1. Open soccer markets, first outcomes, chosen at random
from each shape of book. A book that changed while its history was being fetched is left out.
Prints counts only.
"""

import json
import random
import time
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

from kinds_lib import iso, pages
from pmrt import measure

BOOKS, HISTORY = "https://clob.polymarket.com/books", "https://data-api.polymarket.com/v2/prices-history"
EACH = 150  # books of each shape
now = datetime.now(UTC)


def books(tokens):
    out = {}
    for i in range(0, len(tokens), 200):
        body = json.dumps([{"token_id": t} for t in tokens[i : i + 200]]).encode()
        request = urllib.request.Request(BOOKS, data=body, headers={"User-Agent": measure.USER_AGENT, "Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=30) as response:
            out |= {book["asset_id"]: book for book in json.load(response)}
        time.sleep(0.2)
    return out


def top(book):
    bids = [float(level["price"]) for level in book.get("bids") or [] if float(level["size"]) > 0]
    asks = [float(level["price"]) for level in book.get("asks") or [] if float(level["size"]) > 0]
    return max(bids, default=None), min(asks, default=None)


def shape(bid, ask):
    if bid is None and ask is None:
        return "nobody on either side"
    if bid is None:
        return "nobody bids"
    if ask is None:
        return "nobody sells"
    return "both sides, up to 10 cents apart" if ask - bid <= 0.1000001 else "both sides, wider"


def newest(token):
    time.sleep(0.2)
    try:
        points = measure.http_get_json(HISTORY, {"token_id": token, "interval": "max", "bucket_seconds": 43200}).get("data")
    except urllib.error.HTTPError:
        return None
    return float(points[-1]["price"]) if points else None


markets, _, _ = pages(400, closed="false", tag_id=100350, end_date_min=iso(now), end_date_max=iso(now + timedelta(days=8)))
tokens = [measure.market_tokens(m)[0] for m in markets if measure.market_tokens(m)]
first = books(tokens)
by_shape = defaultdict(list)
for token, book in first.items():
    by_shape[shape(*top(book))].append(token)
rng = random.Random(28)
sample = [t for tokens in by_shape.values() for t in rng.sample(sorted(tokens), min(EACH, len(tokens)))]
with ThreadPoolExecutor(4) as pool:
    said = dict(zip(sample, pool.map(newest, sample)))
again = books(sample)

rows = defaultdict(Counter)
for token in sample:
    bid, ask = top(first[token])
    row = rows[shape(bid, ask)]
    if token not in again or first[token]["timestamp"] != again[token]["timestamp"]:
        row["changed"] += 1
    elif said[token] is None:
        row["none"] += 1
    else:
        gap = abs(said[token] - ((bid or 0.0) + (1.0 if ask is None else ask)) / 2)
        row["same" if gap < 0.0001 else "near" if gap <= 0.00501 else "off"] += 1

print(f"{now:%Y-%m-%d %H:%M} UTC: {len(markets):,} open soccer markets that kick off within 8 days, {len(first):,} order books")
line = "{:<34} {:>9} {:>8} {:>8} {:>10} {:>20} {:>6}"
print(line.format("the order book", "all books", "compared", "the same", "half a cent", "changed or no price", "off"))
total = Counter()
for name in ("both sides, up to 10 cents apart", "both sides, wider", "nobody bids", "nobody sells", "nobody on either side"):
    row = rows[name]
    print(line.format(name, len(by_shape[name]), row["same"] + row["near"] + row["off"], row["same"], row["near"], row["changed"] + row["none"], row["off"]))

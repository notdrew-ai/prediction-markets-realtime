"""What does Gamma say of a book with an empty side? Counts only."""

import json
import time
import urllib.request
from collections import Counter
from datetime import UTC, datetime, timedelta

from kinds_lib import KINDS, iso, pages
from pmrt import measure

now = datetime.now(UTC)


def books(tokens):
    out = {}
    for i in range(0, len(tokens), 200):
        req = urllib.request.Request("https://clob.polymarket.com/books", data=json.dumps([{"token_id": t} for t in tokens[i : i + 200]]).encode(), headers={"User-Agent": measure.USER_AGENT, "Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=30) as r:
            for b in json.load(r):
                out[b["asset_id"]] = b
        time.sleep(0.2)
    return out


def say(name, rows):
    first = {measure.market_tokens(m)[0]: m for m in rows if measure.market_tokens(m)}
    have = books(list(first))
    seen, price = Counter(), Counter()
    for t, m in first.items():
        b = have.get(t)
        if not b:
            continue
        bids = [float(x["price"]) for x in b.get("bids") or [] if float(x["size"]) > 0]
        asks = [float(x["price"]) for x in b.get("asks") or [] if float(x["size"]) > 0]
        shape = "both" if bids and asks else "no bid" if asks else "no ask" if bids else "empty"
        bb, ba, sp = m.get("bestBid"), m.get("bestAsk"), m.get("spread")
        seen[shape, "bestBid " + ("missing" if bb is None else "0" if bb == 0 else "a price"), "bestAsk " + ("missing" if ba is None else "1" if ba == 1 else "0" if ba == 0 else "a price"), "spread " + ("missing" if sp is None else "ask - bid" if abs(sp - ((ba or 0) - (bb or 0))) < 0.0005 else "other")] += 1
        try:
            p0 = float(json.loads(m["outcomePrices"])[0])
        except (KeyError, ValueError, TypeError, IndexError):
            price[shape, "no price"] += 1
            continue
        mid = ((max(bids) if bids else 0) + (min(asks) if asks else 1)) / 2
        price[shape, "outcomePrices[0] is the middle" if abs(p0 - mid) <= 0.0051 else "0.5" if p0 == 0.5 else "something else"] += 1
    print(name, len(rows))
    for k, v in seen.most_common():
        print("  ", v, *k, sep=" | ")
    for k, v in price.most_common():
        print("  ", v, *k, sep=" | ")


four, _, _ = pages(closed="false", tag_id=100350, sports_market_types=KINDS, end_date_min=iso(now), end_date_max=iso(now + timedelta(days=8)))
say("the four kinds", four)
traded, _, _ = pages(20, closed="false", volume_num_min=1000)
say("others, $1,000 traded", [m for m in traded if m.get("sportsMarketType") is None])

"""One-off: what a book snapshot's last_trade_price means. Counts only, no market data.

Subscribes, notes each token's last_trade_price from its snapshot, follows its trades for a
few minutes, subscribes again and compares: is it the token's own last trade, or does a trade
on the other outcome move it too? And how far is a soccer market's endDate from kickoff?"""

import asyncio
import json
import sys
import time
from collections import Counter

import orjson
from websockets.asyncio.client import connect

from pmrt import measure
from pmrt.capture.connection import USER_AGENT, WS_URL, subscribe_message
from pmrt.normalize.book import to_units

MINUTES = float(sys.argv[1])
SOCCER = {"epl", "lal", "bun", "fl1", "sea", "ucl", "uel", "mls", "elc", "por", "ere", "tur", "arg", "bra", "mex", "itc", "cde", "dfb"}


async def follow(tokens, seconds, first, trades):
    async with connect(WS_URL, user_agent_header=USER_AGENT, compression=None, ping_interval=None, max_size=64 << 20, max_queue=4096) as ws:
        await ws.send(subscribe_message(tokens))
        end, beat = time.monotonic() + seconds, time.monotonic()
        while time.monotonic() < end:
            if time.monotonic() - beat > 10:
                await ws.send("PING")
                beat = time.monotonic()
            try:
                frame = await asyncio.wait_for(ws.recv(decode=False), 1)
            except TimeoutError:
                continue
            if frame == b"PONG":
                continue
            data = orjson.loads(frame)
            for event in data if isinstance(data, list) else [data]:
                kind = event.get("event_type")
                if kind == "book" and event["asset_id"] not in first:
                    first[event["asset_id"]] = event.get("last_trade_price")
                elif kind == "last_trade_price" and trades is not None:
                    trades.append((event["asset_id"], to_units(event.get("price")), int(event["timestamp"]), event.get("side"), float(event.get("size") or 0)))


def main():
    raw = Counter()
    hours = Counter()

    def getter(url, params):
        body = measure.http_get_json(url, params)
        for m in body.get("markets") or []:
            slug = measure.market_category(m)
            raw[f"soccer={slug in SOCCER}"] += 1
            if slug in SOCCER and m.get("endDate") and m.get("gameStartTime"):
                from datetime import datetime
                end = datetime.fromisoformat(m["endDate"])
                start = datetime.fromisoformat(m["gameStartTime"].replace(" ", "T").replace("+00", "+00:00") if m["gameStartTime"].endswith("+00") else m["gameStartTime"])
                hours[round((end - start).total_seconds() / 3600, 1)] += 1
        return body

    u = measure.fetch_universe(1000, get_json=getter)
    sibling = {}
    for info in u.market_info.values():
        if len(info["tokens"]) == 2:
            a, b = info["tokens"]
            sibling[a], sibling[b] = b, a
    soccer = [t for t in u.tokens if u.token_category.get(t) in SOCCER]
    busy = u.tokens[:1482]
    rest = [t for t in soccer if t not in set(busy)][:988]
    groups = [g for g in (busy[:494], busy[494:988], busy[988:1482], rest[:494], rest[494:988]) if g]
    first, second = {}, {}
    trades = []

    async def all_of(seconds, into, log):
        await asyncio.gather(*(follow(g, seconds, into, log) for g in groups))

    asyncio.run(all_of(MINUTES * 60, first, trades))
    asyncio.run(all_of(40, second, None))

    index, market_of = {}, {}
    for mid, info in u.market_info.items():
        if len(info["tokens"]) == 2:
            for i, t in enumerate(info["tokens"]):
                index[t], market_of[t] = i, mid
    ONE = 1_000_000

    def pairs(snap):
        out = Counter()
        for a, b in sibling.items():
            if index.get(a) == 0 and a in snap and b in snap:
                x, y = to_units(snap[a]) or None, to_units(snap[b]) or None
                out["both empty" if x is None and y is None else "only the first outcome has one" if y is None
                    else "only the second outcome has one" if x is None else "the same number" if x == y else "add to 1" if x + y == ONE else "neither"] += 1
        return dict(out)

    last = {}
    for asset, price, ts, side, size in trades:
        if asset in market_of and price is not None:
            last[market_of[asset]] = (index[asset], price, side)
    after = Counter()
    for t, v in second.items():
        if market_of.get(t) not in last:
            continue
        i, p, side = last[market_of[t]]
        q = to_units(v) or None
        first_terms = p if i == 0 else ONE - p
        own_terms = p if index[t] == i else ONE - p
        after[f"token {index[t]}, traded {i}: " + ("empty" if q is None else "first outcome's terms" if q == first_terms and first_terms != own_terms
              else "both ways equal" if q == first_terms == own_terms else "its own terms" if q == own_terms else "as the event said" if q == p else "something else")] += 1
    print(json.dumps({"tokens": len(first), "again": len(second), "trades": len(trades), "markets_traded": len(last),
                      "pairs_first": pairs(first), "pairs_second": pairs(second), "after": dict(sorted(after.items()))}, indent=1))


main()

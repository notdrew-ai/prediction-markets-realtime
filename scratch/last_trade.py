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
                    trades.append((event["asset_id"], to_units(event.get("price"))))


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

    forms = Counter()
    for v in first.values():
        forms["none" if v in (None, "") else "0.5" if to_units(v) == 500_000 else "other"] += 1
    pairs = Counter()
    for a, b in sibling.items():
        if a < b and a in first and b in first:
            x, y = to_units(first[a]), to_units(first[b])
            if x is None or y is None:
                pairs["one is empty"] += 1
            elif x + y == 1_000_000:
                pairs["add to 1" + (" (both 0.5)" if x == 500_000 else "")] += 1
            else:
                pairs["don't add to 1" + (", one is 0.5" if 500_000 in (x, y) else "")] += 1
    own, market_last = {}, {}
    for asset, price in trades:
        own[asset] = price
        market_last[asset] = price
        if asset in sibling and price is not None:
            market_last[sibling[asset]] = 1_000_000 - price
    after = Counter()
    for asset, v in second.items():
        now = to_units(v)
        before = to_units(first.get(asset))
        if asset in own:
            mirrored = market_last[asset]
            after["own trades: " + ("= own last" if now == own[asset] else "= 1 - the sibling's later trade" if now == mirrored else "neither")] += 1
        elif asset in market_last:
            after["only the sibling traded: " + ("unchanged" if now == before and now != market_last[asset] else "= 1 - its last" if now == market_last[asset] and now != before else "both the same" if now == before else "neither")] += 1
        else:
            after["no trades: " + ("unchanged" if now == before else "changed")] += 1
    print(json.dumps({"tokens": len(first), "again": len(second), "trades": len(trades), "listed": raw, "soccer_tokens": len(soccer),
                      "first_snapshot": forms, "pairs": pairs, "after": after, "soccer_end_minus_start_hours": hours.most_common(12)}, indent=1))


main()

"""One-off: can the listing API's lastTradePrice say in which outcome's terms a market last
traded? (A snapshot gives one number for both outcomes, in either one's terms.) Counts only."""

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

ONE = 1_000_000


async def follow(tokens, seconds, snaps, trades):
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
                if kind == "book" and event["asset_id"] not in snaps:
                    snaps[event["asset_id"]] = to_units(event.get("last_trade_price")) or None
                elif kind == "last_trade_price" and trades is not None:
                    trades.append((event["asset_id"], to_units(event.get("price")), int(event["timestamp"]), event.get("side")))


def gamma(ids):
    out = {}
    for i in range(0, len(ids), 50):
        body = measure.http_get_json("https://gamma-api.polymarket.com/markets", {"limit": 50, "id": ids[i : i + 50]})
        for m in body if isinstance(body, list) else body.get("markets") or body.get("data") or []:
            out[str(m["id"])] = (to_units(m.get("lastTradePrice")) or None, to_units(m.get("bestBid")), to_units(m.get("bestAsk")))
        time.sleep(0.2)
    return out


def main():
    u = measure.fetch_universe(1000)
    infos = {mid: info for mid, info in u.market_info.items() if len(info["tokens"]) == 2}
    busy = [t for t in u.tokens if u.token_market[t] in infos]
    tokens = busy[:1976] + busy[6000:6988]
    groups = [tokens[i : i + 494] for i in range(0, len(tokens), 494)]
    trades, again, fresh = [], {}, {}

    async def all_of(seconds, into, log):
        await asyncio.gather(*(follow(g, seconds, into, log) for g in groups))

    asyncio.run(all_of(float(sys.argv[1]) * 60, fresh, trades))
    asyncio.run(all_of(30, again, None))
    asked = time.time() * 1000
    index = {t: (mid, i) for mid, info in infos.items() for i, t in enumerate(info["tokens"])}
    listed = gamma(sorted({index[t][0] for t in again}))
    last = {}
    for asset, price, ts, side in trades:
        mid, i = index[asset]
        last[mid] = (price if i == 0 else ONE - price, ts, side, i, price)
    seen, unseen, near = Counter(), Counter(), Counter()
    for mid, (g, bid, ask) in listed.items():
        q = again.get(infos[mid]["tokens"][0])
        if mid in last:
            f, ts, side, i, p = last[mid]
            age = "under 1 min" if asked - ts < 60_000 else "under 5 min" if asked - ts < 300_000 else "5 min or more"
            what = "both ways equal" if f == ONE - f and g == f else "first outcome's terms" if g == f else "second outcome's terms" if g == ONE - f else "something else"
            seen[f"listing: {what}, traded {age} before"] += 1
            seen[f"snapshot: {'as traded' if q == p else 'mirrored' if q == ONE - p else 'something else'}; taker {side}"] += 1
        elif q is None or g is None:
            unseen[f"snapshot {'empty' if q is None else 'has one'}, listing {'empty' if g is None else 'has one'}"] += 1
        else:
            unseen["the same number" if g == q else "mirrored" if g == ONE - q else "something else"] += 1
        if g is not None and q is not None and g in (q, ONE - q) and g != ONE - g and bid is not None and ask is not None:
            middle = (bid + ask) / 2
            near["nearer the middle: the listing's" if abs(g - middle) < abs(ONE - g - middle) else "nearer the middle: the other one"] += 1
            near[f"spread {'over' if ask - bid > 100_000 else 'up to'} 10 cents, " + ("listing's nearer" if abs(g - middle) < abs(ONE - g - middle) else "other nearer")] += 1
    print(json.dumps({"tokens": len(again), "markets": len(listed), "trades": len(trades), "markets_traded": len(last),
                      "traded_while_watching": dict(sorted(seen.items())), "not_traded": dict(sorted(unseen.items())), "near": dict(sorted(near.items()))}, indent=1))


main()

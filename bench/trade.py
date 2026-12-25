"""Scratch: one trade event as it comes with `custom_feature_enabled`, and without. A sample of two."""

from __future__ import annotations

import asyncio
import sys
import time

import orjson
import websockets

sys.path.insert(0, "bench")
from results import get  # noqa: E402

from pmrt import measure  # noqa: E402
from pmrt.capture.connection import WS_URL  # noqa: E402


async def listen(tokens, extra, minutes):
    seen = {}
    async with websockets.connect(WS_URL, max_size=None, ping_interval=None) as ws:
        await ws.send(orjson.dumps({"assets_ids": tokens, "type": "market"} | extra).decode())
        end, ping = time.time() + minutes * 60, 0.0
        while time.time() < end:
            if time.time() - ping > 10:
                ping = time.time()
                await ws.send("PING")
            try:
                raw = await asyncio.wait_for(ws.recv(), 1)
            except TimeoutError:
                continue
            if "last_trade_price" in raw and '"event_type":"last_trade_price"' in raw.replace(" ", ""):
                event = orjson.loads(raw)
                event = event[0] if isinstance(event, list) else event
                seen.setdefault((event["asset_id"], event["timestamp"], event["size"], event["price"]), raw)
    return seen


async def main():
    body = get(closed="false", limit=100, order="volume24hr", ascending="false")
    tokens = [t for m in body["markets"] for t in measure.market_tokens(m)]
    on, off = await asyncio.gather(listen(tokens, {"custom_feature_enabled": True}, 4), listen(tokens, {}, 4))
    both = [k for k in on if k in off]
    print("trades", len(on), len(off), "in both", len(both), "written the same", sum(on[k] == off[k] for k in both))
    for k in both[:2]:
        print("asking    ", on[k])
        print("not asking", off[k])


asyncio.run(main())

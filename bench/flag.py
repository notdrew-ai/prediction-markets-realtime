"""Scratch: what a connection gets with `custom_feature_enabled`, and without it from the start.

The same busy markets on two connections for some minutes. Prints, for each: messages and bytes by type,
and which fields each type of message has. Counts and field names only.
"""

from __future__ import annotations

import asyncio
import collections
import json
import sys
import time

import orjson
import websockets

sys.path.insert(0, "bench")
from results import get  # noqa: E402

from pmrt import measure  # noqa: E402
from pmrt.capture.connection import WS_URL  # noqa: E402


async def listen(tokens, extra, minutes):
    counts, sizes, fields = collections.Counter(), collections.Counter(), collections.defaultdict(set)
    changes, best = 0, 0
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
            if raw == "PONG":
                continue
            body = orjson.loads(raw)
            kinds = set()
            for event in body if isinstance(body, list) else [body]:
                kind = event.get("event_type")
                kinds.add(kind)
                counts[kind] += 1
                fields[kind] |= set(event)
                for change in event.get("price_changes") or ():
                    changes += 1
                    best += "best_bid" in change and "best_ask" in change
                    fields["one change"] |= set(change)
            sizes["+".join(sorted(map(str, kinds)))] += len(raw)
    return {
        "messages": dict(counts),
        "bytes": dict(sizes),
        "price changes, and those with the best prices": [changes, best],
        "fields": {k: sorted(v) for k, v in fields.items()},
    }


async def main(minutes):
    body = get(closed="false", limit=100, order="volume24hr", ascending="false")
    tokens = [t for m in body["markets"] for t in measure.market_tokens(m)]
    on, off = await asyncio.gather(
        listen(tokens, {"custom_feature_enabled": True}, minutes), listen(tokens, {}, minutes)
    )
    print("tokens", len(tokens), "minutes", minutes)
    for name, got in (("asking", on), ("not asking", off)):
        print(name)
        for k, v in got.items():
            if k != "fields":
                print("   ", k, json.dumps(v))
    same = {k: on["fields"].get(k) == off["fields"].get(k) for k in off["fields"]}
    print("same fields", json.dumps(same))
    print("fields without asking", json.dumps(off["fields"]))
    total = lambda d: sum(d.values())  # noqa: E731
    print(
        "without asking:",
        f"{1 - total(off['messages']) / total(on['messages']):.1%} fewer messages,",
        f"{1 - total(off['bytes']) / total(on['bytes']):.1%} fewer bytes",
    )


asyncio.run(main(float(sys.argv[1])))

"""One-off: how the feed's messages are written (key order, value types, sizes), so the
normalizer's quick checks match them. Names, types and counts only, no market data."""

import asyncio
import re
import sys
import time
from collections import Counter

import orjson
from websockets.asyncio.client import connect

from pmrt import measure
from pmrt.capture.connection import USER_AGENT, WS_URL, subscribe_message

shapes, places, sizes, entries, types, heads, many = Counter(), Counter(), Counter(), Counter(), Counter(), Counter(), Counter()


def look(frame):
    data = orjson.loads(frame)
    heads["list" if isinstance(data, list) else "object"] += 1
    for event in data if isinstance(data, list) else [data]:
        kind = event.get("event_type")
        shapes[kind, tuple(event)] += 1
        sizes[kind, len(frame) // 200 * 200] += 1
        if not isinstance(data, list):
            text = re.search(rb'"event_type"\s*:\s*"[a-z_]+"', frame)
            places[kind, "start" if text.start() < 40 else "end" if len(frame) - text.end() < 40 else "middle", text.group()] += 1
        for change in event.get("price_changes") or ():
            entries[tuple(change)] += 1
            for key in ("epoch", "seq", "size", "price", "best_bid", "best_ask", "side"):
                types[key, type(change.get(key)).__name__] += 1
        many[len(event.get("price_changes") or ())] += 1


async def follow(tokens, seconds):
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
            if frame != b"PONG":
                look(frame)


def main():
    tokens = measure.fetch_universe(200_000.0).tokens[:900]
    asyncio.run(follow(tokens, float(sys.argv[1])))
    for name, counter in (("frames", heads), ("keys", shapes), ("event_type is at", places), ("bytes", sizes), ("entry keys", entries), ("entry types", types), ("entries a frame", many)):
        print("==", name)
        for key, n in counter.most_common(30):
            print(f"{n:8}  {key}")


main()

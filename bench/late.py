"""Scratch: do tokens added to an open connection get the events behind `custom_feature_enabled`?

short: the same busy markets on three connections. One subscribes to all of them when it opens. The
others open with one market and add the rest with an `operation` frame, without and with the flag.
Counts the custom events (best_bid_ask) of the added tokens on each.

long: capture as it runs on the server (every market, listed again every 5 minutes, new ones added to
open connections), without or with the flag on those additions. At the end it asks Gamma which of the
followed markets closed meanwhile, and compares: announced or not, there from the start or added.
Prints counts only.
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
from results import Events, get, spread, when  # noqa: E402

from pmrt import measure  # noqa: E402
from pmrt.capture import connection  # noqa: E402
from pmrt.capture.__main__ import SOCCER_MATCH_WINNERS  # noqa: E402
from pmrt.capture.service import CaptureService  # noqa: E402

URL = connection.WS_URL


def flagged(tokens, operation):
    message = {"assets_ids": list(tokens), "operation": operation}
    if operation == "subscribe":
        message["custom_feature_enabled"] = True
    return orjson.dumps(message).decode()


async def listen(first, added, flag, minutes):
    """One connection: events by type, for the added tokens and for the first ones."""
    counts = {"added": collections.Counter(), "first": collections.Counter()}
    added_set, first_set = set(added), set(first)
    async with websockets.connect(URL, max_size=None, ping_interval=None) as ws:
        await ws.send(connection.subscribe_message(first))
        if added:
            await asyncio.sleep(5)
            await ws.send(flagged(added, "subscribe") if flag else connection.operation_message(added, "subscribe"))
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
            for event in body if isinstance(body, list) else [body]:
                kind = event.get("event_type")
                assets = [event.get("asset_id")] + [c.get("asset_id") for c in event.get("price_changes") or ()]
                for name, group in (("added", added_set), ("first", first_set)):
                    if any(a in group for a in assets if a):
                        counts[name][kind] += 1
    return {name: dict(c) for name, c in counts.items()}


async def short(minutes):
    body = get(closed="false", limit=60, order="volume24hr", ascending="false")
    markets = [measure.market_tokens(m) for m in body["markets"]]
    markets = [m for m in markets if m]
    first, rest = markets[0], [t for m in markets[1:] for t in m]
    out = await asyncio.gather(
        listen(first + rest, [], False, minutes), listen(first, rest, False, minutes), listen(first, rest, True, minutes)
    )
    return {"markets": len(markets), "all when it opens": out[0], "added without the flag": out[1], "added with the flag": out[2]}


async def long(minutes, flag):
    if flag:
        connection.operation_message = flagged
    listed, first_listing = {}, set()

    def fetch():
        universe = measure.fetch_universe(1000, also=(SOCCER_MATCH_WINNERS,))
        now = time.time()
        for market in universe.market_info:
            listed.setdefault(market, now)
        if not first_listing:
            first_listing.update(universe.market_info)
        return universe

    events, stop, started = Events(), asyncio.Event(), {}

    def on_started():
        started["at"] = time.time()
        asyncio.get_running_loop().call_later(minutes * 60, stop.set)

    service = CaptureService(events, fetch, refresh_s=300, on_started=on_started)
    await service.run(stop)
    ended = time.time()
    time.sleep(330)  # until the listing shows the last ones
    closed, ids = {}, sorted(listed)
    for at in range(0, len(ids), 100):
        for m in get(id=ids[at : at + 100], closed="true", limit=100)["markets"]:
            closed[str(m["id"])] = m
        time.sleep(0.1)
    begin = started["at"]
    # Followed when it closed: listed a minute before, so it had been subscribed
    truth = {
        i: m for i, m in closed.items() if begin <= (when(m.get("closedTime")) or 0) <= ended and listed[i] + 60 < when(m["closedTime"])
    }
    table = collections.Counter(
        ("there from the start" if i in first_listing else "added later", "announced" if i in events.seen else "not announced") for i in truth
    )
    lag = [events.seen[i][0] - when(truth[i]["closedTime"]) for i in truth if i in events.seen]
    return {
        "additions": "with the flag" if flag else "without the flag",
        "minutes": round((ended - begin) / 60, 1),
        "followed": len(listed),
        "added_later": len(set(listed) - first_listing),
        "closed_meanwhile": len(truth),
        "table": [[*k, n] for k, n in sorted(table.items())],
        "seconds_from_closed_to_the_event": spread(lag),
        "closes": dict(sum((collections.Counter(c.closes) for c in service.connections), collections.Counter())),
    }


if __name__ == "__main__":
    what, minutes = sys.argv[1], float(sys.argv[2])
    result = asyncio.run(short(minutes) if what == "short" else long(minutes, what == "with"))
    print(json.dumps(result, indent=1), flush=True)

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
from results import Events, get, when  # noqa: E402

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
    listed, first_listing, last, gone, back = {}, set(), {}, {}, collections.Counter()

    def fetch():
        universe = measure.fetch_universe(1000, also=(SOCCER_MATCH_WINNERS,))
        now = time.time()
        for market in universe.market_info:
            listed.setdefault(market, now)
            if market in gone:
                del gone[market]
                back[market] += 1
        for market in set(last) - set(universe.market_info):
            gone.setdefault(market, now)
        last.clear()
        last.update(dict.fromkeys(universe.market_info))
        if not first_listing:
            first_listing.update(universe.market_info)
        return universe

    events, stop, started = Events(), asyncio.Event(), {}

    def on_started():
        started["at"] = time.time()
        asyncio.get_running_loop().call_later(minutes * 60, stop.set)

    service = CaptureService(events, fetch, refresh_s=300, on_started=on_started)
    added_to = collections.Counter()
    add = connection.Connection.add

    def counted(self, tokens):
        added_to[self.name] += 1
        for t in tokens:
            conn_of[t] = self.name
        return add(self, tokens)

    conn_of = {}
    connection.Connection.add = counted
    await service.run(stop)
    ended = time.time()
    time.sleep(330)  # until the listing shows the last ones
    closed, ids = {}, sorted(listed)
    for at in range(0, len(ids), 100):
        for m in get(id=ids[at : at + 100], closed="true", limit=100)["markets"]:
            closed[str(m["id"])] = m
        time.sleep(0.1)
    begin = started["at"]
    truth = {
        i: m for i, m in closed.items() if begin <= (when(m.get("closedTime")) or 0) <= ended and listed[i] + 60 < when(m["closedTime"])
    }
    rows = []
    for i, m in truth.items():
        at = when(m["closedTime"])
        rows.append(
            {
                "group": "there from the start" if i in first_listing else "added later",
                "announced": i in events.seen,
                "listed_minutes_before_it_closed": round((at - listed[i]) / 60, 1),
                "left_the_listing_s_after_it_closed": round(gone[i] - at) if i in gone else None,
                "event_s_after_it_closed": round(events.seen[i][0] - at, 1) if i in events.seen else None,
                "was_away_and_came_back": back[i],
                "minutes_before_the_end": round((ended - at) / 60, 1),
                "kind": (m.get("slug") or "").split("-")[0],
            }
        )
    table = collections.Counter((r["group"], bool(r["was_away_and_came_back"]), r["announced"]) for r in rows)
    return {
        "additions": "with the flag" if flag else "without the flag",
        "minutes": round((ended - begin) / 60, 1),
        "followed": len(listed),
        "added_later": len(set(listed) - first_listing),
        "came_back": sum(back.values()),
        "connections_with_additions": len(added_to),
        "closed_meanwhile": len(truth),
        "group, came back, announced": [[*k, n] for k, n in sorted(table.items())],
        "closes": dict(sum((collections.Counter(c.closes) for c in service.connections), collections.Counter())),
        "not_announced": [r for r in rows if not r["announced"]],
        "announced_though_added": [r for r in rows if r["announced"] and (r["group"] == "added later" or r["was_away_and_came_back"])],
    }


if __name__ == "__main__":
    what, minutes = sys.argv[1], float(sys.argv[2])
    result = asyncio.run(short(minutes) if what == "short" else long(minutes, what == "with"))
    for key, value in result.items():
        if isinstance(value, list):
            print(key)
            for row in value:
                print("   ", json.dumps(row))
        else:
            print(key, json.dumps(value))
    sys.stdout.flush()

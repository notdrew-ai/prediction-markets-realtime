"""Scratch: how unevenly the feed is spread over the connections, and what one of them has to carry.

Capture as on the server, with 494 tokens a connection or fewer, for some minutes. Counts the bytes each
connection receives, second by second, and prints how they compare. Counts only.
"""

from __future__ import annotations

import asyncio
import collections
import json
import sys
import time

from pmrt import measure
from pmrt.capture.__main__ import SOCCER_MATCH_WINNERS
from pmrt.capture.frames import DATA
from pmrt.capture.service import CaptureService


class Count:
    def __init__(self):
        self.by_second = collections.defaultdict(collections.Counter)  # connection -> second -> bytes
        self.frames = collections.Counter()
        self.on = False

    def send(self, record):
        if self.on and record.kind == DATA:
            self.by_second[record.conn][record.recv_ns // 1_000_000_000] += len(record.payload)
            self.frames[record.conn] += 1

    def end_round(self):
        return None

    def poll(self):
        return None

    def flush(self, timeout_s):
        return 0

    def stats(self):
        return {}


def spread(values):
    v = sorted(values)
    at = lambda q: v[min(len(v) - 1, int(q * len(v)))]  # noqa: E731
    return {"mean": round(sum(v) / len(v)), "p50": round(at(0.5)), "p90": round(at(0.9)), "max": round(v[-1])}


async def main(tokens, minutes):
    count, stop = Count(), asyncio.Event()

    def on_started():
        loop = asyncio.get_running_loop()
        loop.call_later(60, setattr, count, "on", True)  # without the snapshots
        loop.call_later(60 + minutes * 60, stop.set)

    service = CaptureService(
        count,
        lambda: measure.fetch_universe(1000, also=(SOCCER_MATCH_WINNERS,)),
        max_tokens=tokens,
        refresh_s=3600,
        on_started=on_started,
    )
    await service.run(stop)
    seconds = minutes * 60
    mean = {c: sum(s.values()) / seconds / 1000 for c, s in count.by_second.items()}
    total = sum(mean.values())
    busiest = {}  # each connection's busiest 10 seconds, in KB a second
    for c, s in count.by_second.items():
        tens = collections.Counter()
        for second, n in s.items():
            tens[second // 10] += n
        busiest[c] = max(tens.values()) / 10 / 1000
    top = sorted(mean.values(), reverse=True)
    print("tokens a connection", tokens, "connections", len(service.connections), "minutes", minutes)
    print("in all, KB a second", round(total), "frames a second", round(sum(count.frames.values()) / seconds))
    print("KB a second by connection", json.dumps(spread(mean.values())))
    print("in its busiest 10 seconds", json.dumps(spread(busiest.values())))
    print("share of the busiest connection", f"{top[0] / total:.1%}", "of the five busiest", f"{sum(top[:5]) / total:.1%}")
    print("closes", dict(sum((collections.Counter(c.closes) for c in service.connections), collections.Counter())))
    print("done", time.strftime("%H:%M UTC", time.gmtime()))


asyncio.run(main(int(sys.argv[1]), float(sys.argv[2])))

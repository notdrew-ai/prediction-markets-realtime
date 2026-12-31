"""Does a book that comes again after a gap say whether a change was missed before it? On the live feed: all
connections are cut four times, and meanwhile the changes of some markets are thrown away here, as if their
updates had just stopped. The count has to find exactly those, and nothing else. Counts only."""

import asyncio
import time
from collections import Counter
from datetime import UTC, datetime

import orjson

from pmrt import lanes, measure, soccer
from pmrt.capture import service as service_module
from pmrt.capture.__main__ import run_loop
from pmrt.capture.frames import CONTROL
from pmrt.normalize.processor import ON_TIME_MS, Processor

dropped_last: dict[str, int] = {}  # token -> Polymarket's time of the newest change thrown away
dropping: set[str] = set()  # markets
own_against_ours = Counter()
looked: dict[str, str] = {}  # token -> what its copy after a cut said, for the ones with changes thrown away


def say(*parts):
    print(f"{datetime.now(UTC):%H:%M:%S}", *parts, flush=True)


class Sink:
    broken = None

    def __init__(self, processor):
        self.processor = processor
        self.last_change: dict[str, int] = {}

    def send(self, r):
        payload = r.payload
        if r.kind != CONTROL:
            try:
                data = orjson.loads(payload)
            except orjson.JSONDecodeError:
                say("not JSON:", payload[:80])
                return
            events = data if isinstance(data, list) else [data]
            keep = []
            for e in events:
                kind = e.get("event_type")
                if kind == "price_change":
                    ts = int(e["timestamp"])
                    gone = e.get("market") in dropping
                    for c in e["price_changes"]:
                        if gone:
                            dropped_last[c["asset_id"]] = ts
                        else:
                            self.last_change[c["asset_id"]] = ts
                    if gone:
                        continue
                elif kind == "book":
                    token, own = str(e["asset_id"]), int(e.get("timestamp") or 0)
                    track = self.processor.tracks.get(token)
                    if track is not None and token not in dropped_last and token in self.last_change and track.book.seq == e.get("seq"):
                        d = own - self.last_change[token]
                        own_against_ours["the same" if d == 0 else "within a second" if abs(d) <= 1000 else "earlier" if d < 0 else "later"] += 1
                    if token in dropped_last and token in self.processor.unsynced and token not in looked:
                        cut = self.processor.cut_ms.get(self.processor.asset_conn.get(token, ""))
                        ours = track.book if track else None
                        looked[token] = (
                            "no book here" if ours is None else "no cut known" if cut is None
                            else "another epoch" if ours.epoch != str(e.get("epoch"))
                            else "same number" if ours.seq == e.get("seq")
                            else "changed again after the cut" if own > cut
                            else "changed in the 5 s before" if own >= cut - ON_TIME_MS
                            else "found"
                        )
                    if e.get("market") in dropping and token in self.processor.tracks and token not in self.processor.unsynced:
                        continue  # a whole book after a trade: it would tell
                keep.append(e)
            if len(keep) != len(events):
                if not keep:
                    return
                payload = orjson.dumps(keep)
        self.processor.record(r.conn, r.kind, payload, r.recv_ns, None)

    def end_round(self):
        return None

    poll = end_round

    def flush(self, timeout_s):
        return 0

    def stats(self):
        return {}


async def amain():
    processor = Processor(lane=0)
    sink = Sink(processor)

    def fetch():
        return lanes.keep(measure.fetch_universe(1000, also=soccer.listings(datetime.now(UTC))), 4, 3)

    service = service_module.CaptureService(sink, fetch)
    stop, started = asyncio.Event(), asyncio.Event()
    service.on_started = started.set
    running = asyncio.create_task(service.run(stop))
    await started.wait()
    say("connections:", len(service.connections))
    for n, wait_s in enumerate((90, 240, 240, 240), 1):
        await asyncio.sleep(wait_s)
        before = Counter(processor.until_gaps)
        cut = int(time.time() * 1000)
        should = {t for t, ts in dropped_last.items() if ts < cut - ON_TIME_MS}
        maybe = {t for t, ts in dropped_last.items() if ts >= cut - ON_TIME_MS}
        for conn in service.connections:
            if conn.ws is not None:
                conn.ws.disconnect(graceful=False)
        dropping.clear()
        looked.clear()
        await asyncio.sleep(45)
        found = Counter(processor.until_gaps) - before
        say(f"cut {n}: books that came again {sum(found.values())}, {dict(found)}; thrown away before: "
            f"{len(should)} tokens' changes, and {len(maybe)} with one in the last 5 s")
        say("   of the ones thrown away for longer:", dict(Counter(looked.get(t, "never came again") for t in should)),
            "with one in the last 5 s:", dict(Counter(looked.get(t, "never came again") for t in maybe)))
        say("   numbers:", dict(processor.seq), "missing:", processor.missing, "unsynced:", len(processor.unsynced))
        dropped_last.clear()
        if n in (1, 2, 3):
            markets = sorted({t.market for t in processor.tracks.values()})
            dropping.update(markets[n :: max(1, len(markets) // 400)][:400])
            say("   from now on thrown away:", len(dropping), "markets")
    say("a new copy's own time against the last change here, at the same number:", dict(own_against_ours))
    say("levels:", dict(processor.levels), "summary:", processor.summary()["books_until_gaps"])
    stop.set()
    await asyncio.gather(running, return_exceptions=True)


run_loop(amain())

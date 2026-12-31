"""What does Polymarket's market channel send when a token that's subscribed already is subscribed again? The
whole book, in the same connection, in line with the changes? Counts only."""

import asyncio
import time
from collections import Counter, defaultdict
from datetime import UTC, datetime

import orjson

from pmrt import measure, soccer
from pmrt.capture.connection import Connection
from pmrt.capture.frames import CONTROL
from pmrt.normalize.processor import Processor


class Sink:
    broken = None

    def __init__(self):
        self.books = defaultdict(list)  # token -> when, epoch, number, and the newest change's number then
        self.last = {}  # token -> epoch, number of the newest change or book
        self.holes = Counter()
        self.changes = 0
        self.processor = Processor()

    def send(self, r):
        self.processor.record(r.conn, r.kind, r.payload, r.recv_ns, (r.session, r.seq))
        if r.kind == CONTROL:
            return
        try:
            data = orjson.loads(r.payload)
        except orjson.JSONDecodeError:
            print("  not JSON:", r.payload[:200], flush=True)
            return
        for e in data if isinstance(data, list) else [data]:
            if e.get("event_type") == "book":
                token = str(e["asset_id"])
                self.books[token].append((time.time(), e.get("epoch"), e.get("seq"), self.last.get(token)))
                self.last[token] = (e.get("epoch"), e.get("seq"))
            elif e.get("event_type") == "price_change":
                for c in e["price_changes"]:
                    self.changes += 1
                    token = str(c["asset_id"])
                    before = self.last.get(token)
                    if before and before[0] == c.get("epoch"):
                        self.holes[min(9, max(-9, c["seq"] - before[1] - 1))] += 1
                    self.last[token] = (c.get("epoch"), c.get("seq"))


async def main():
    markets = [m for page in measure.market_pages({"tag_id": soccer.TAG, "sports_market_types": soccer.WINNERS}) for m in page]
    kinds = [m for page in measure.market_pages(soccer.listings(datetime.now(UTC))[1]) for m in page]
    tokens = [t for m in (markets[:60] + kinds[:: max(1, len(kinds) // 180)][:180]) for t in measure.market_tokens(m)][:490]
    sink, stop = Sink(), asyncio.Event()
    conn = Connection("c000", tokens, sink)
    task = asyncio.create_task(conn.run(stop))
    for step, operations in (
        ("the first time", ()),
        ("subscribe again", ("subscribe",)),
        ("subscribe again, once more", ("subscribe",)),
        ("unsubscribe and subscribe", ("unsubscribe", "subscribe")),
        ("a tenth of them: subscribe again", ("subscribe", 10)),
        ("a tenth of them: unsubscribe and subscribe", ("unsubscribe", "subscribe", 10)),
        ("a reconnect", None),
    ):
        before = {t: len(v) for t, v in sink.books.items()}
        holes, changes = Counter(sink.holes), sink.changes
        asked = time.time()
        if operations is None:
            conn.ws.disconnect(graceful=False)
        else:
            every = operations[-1] if operations and type(operations[-1]) is int else 1
            for operation in operations:
                if type(operation) is str:
                    conn._operation(tokens[::every], operation)
        await asyncio.sleep(45)
        new = {t: v[before.get(t, 0):] for t, v in sink.books.items() if len(v) > before.get(t, 0)}
        took = sorted(v[0][0] - asked for v in new.values())
        same = Counter(
            "nothing before" if v[0][3] is None else "another epoch" if v[0][3][0] != v[0][1] else
            "same number" if v[0][3][1] == v[0][2] else "ahead" if v[0][2] > v[0][3][1] else "older" for v in new.values()
        )
        print(f"{step}: {len(new)} of {len(tokens)} tokens got a book", f"after {took[0]:.2f} to {took[-1]:.2f} s" if took else "",
              dict(same), f"changes meanwhile: {sink.changes - changes}, numbers skipped: {dict(sink.holes - holes)}", flush=True)
    print("levels, book against rebuilt book:", dict(sink.processor.levels), "numbers:", dict(sink.processor.seq))
    stop.set()
    await task


asyncio.run(main())

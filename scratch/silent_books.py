"""Why 13 of 1,243 prices of the server's check have no reason (run 53020816355). Two candidates:

- a token's updates just stop, and nothing says so: every half hour this asks for all books again on new
  connections. A book whose number is still behind the new one's a minute and a half later has missed changes.
- Polymarket's history looks at an old book: at the end, every one-minute look of soccer's first outcomes is
  compared with the book that was rebuilt here at that moment.

Capture and the books run in this one process, for a quarter of all markets, as on the server otherwise.
Counts and times only, no prices."""

import asyncio
import os
import time
from bisect import bisect_right
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime

import orjson

from pmrt import lanes, measure, prices, soccer
from pmrt.capture import service as service_module
from pmrt.capture.__main__ import run_loop
from pmrt.capture.connection import Connection
from pmrt.capture.frames import CONTROL
from pmrt.measure import as_int
from pmrt.normalize.book import to_units
from pmrt.normalize.processor import Processor, _epoch

MINUTES, LANE, LANES = float(os.environ["MINUTES"]), int(os.environ["LANE"]), 4
FIRST_S, EVERY_S = 600, 1800
CENT = prices.CENT

how: dict[str, tuple[str, float]] = {}  # token -> how it was subscribed, and when
firsts: dict[str, str] = {}  # soccer's first outcomes -> kind
mids: dict[str, list[tuple[float, int | None]]] = defaultdict(list)
fresh_tops: dict[str, list[tuple[float, int | None]]] = defaultdict(list)
stale_seen: dict[str, int] = {}


def say(*parts):
    print(f"{datetime.now(UTC):%H:%M:%S}", *parts, flush=True)


class Watched(Connection):
    def add(self, tokens):
        new = super().add(tokens)
        is_open = self.ws is not None and not self.ws.is_disconnected
        for token in new:
            how[token] = ("added live" if is_open else "at connect", time.time())
        return new


service_module.Connection = Watched


class Direct:
    broken = None

    def __init__(self, processor):
        self.processor = processor

    def send(self, r):
        self.processor.record(r.conn, r.kind, r.payload, r.recv_ns, (r.session, r.seq))

    def end_round(self):
        return None

    poll = end_round

    def flush(self, timeout_s):
        return 0

    def stats(self):
        return {}


class Events:
    def __init__(self):
        self.closes = Counter()
        self.service = None

    def frames(self, *_):
        return None

    packets = frames

    def opened(self, name):
        for conn in self.service.connections:
            if conn.name == name:
                now = time.time()
                for token in conn.tokens:
                    how[token] = ("at connect", now)

    def closed(self, name, reason):
        self.closes[reason] += 1


class Fresh:
    broken = None

    def __init__(self):
        self.books = {}

    def send(self, r):
        if r.kind == CONTROL:
            return
        data = orjson.loads(r.payload)
        for e in data if isinstance(data, list) else [data]:
            if isinstance(e, dict) and e.get("event_type") == "book" and str(e.get("asset_id")) not in self.books:
                bids = [to_units(x.get("price")) for x in e.get("bids") or [] if float(x.get("size") or 0) > 0]
                asks = [to_units(x.get("price")) for x in e.get("asks") or [] if float(x.get("size") or 0) > 0]
                top = middle(max(bids, default=None), min(asks, default=None))
                self.books[str(e["asset_id"])] = (_epoch(e.get("epoch")), as_int(e.get("seq")), top, time.time())


def middle(bid, ask):
    return None if bid is None and ask is None else prices.middle(bid, ask)


def ours(processor, token):
    track = processor.tracks.get(token)
    if track is None or token in processor.unsynced:
        return None
    return track.book


cutting = asyncio.Event()
cuts = Counter()


async def cutter(service, stop):
    """One connection after the other is cut, like the server's, which lose hundreds a day."""
    n = 0
    while not stop.is_set():
        await asyncio.sleep(20)
        if cutting.is_set():
            conn = service.connections[n % len(service.connections)]
            n += 1
            if conn.ws is not None and not conn.ws.is_disconnected:
                conn.ws.disconnect(graceful=False)
                cuts[conn.name] += 1


async def check(service, processor, label):
    groups = [list(c.tokens) for c in service.connections if c.tokens]
    wanted = sum(len(g) for g in groups)
    fresh, stop = Fresh(), asyncio.Event()
    tasks = [
        asyncio.create_task(Connection(f"x{n:03d}", g, fresh).run(stop, wait_s=n * 0.3)) for n, g in enumerate(groups)
    ]
    for _ in range(120):
        await asyncio.sleep(1)
        if len(fresh.books) >= wanted:
            break
    stop.set()
    await asyncio.gather(*tasks, return_exceptions=True)
    for token, (_, _, top, at) in fresh.books.items():
        if token in firsts:
            fresh_tops[token].append((at, top))

    def behind():
        found = {}
        for token, (epoch, seq, top, _) in fresh.books.items():
            book = ours(processor, token)
            if book is None:
                found[token] = ("no book here", None, None)
            elif book.epoch != epoch:
                found[token] = ("another epoch", None, top)
            elif book.seq is not None and seq is not None and book.seq < seq:
                found[token] = ("behind", seq - book.seq, top)
        return found

    await asyncio.sleep(30)
    first = behind()
    await asyncio.sleep(60)
    still = {t: v for t, v in behind().items() if t in first}
    why = Counter(v[0] for v in still.values())
    say(f"{label}: {wanted} tokens, {len(fresh.books)} new books; not there after 30 s: {len(first)}, after 90 s: {len(still)}", dict(why))
    now = time.time()
    rows = Counter()
    ages, gaps, conns, kinds = [], [], Counter(), Counter()
    owner = {t: c.name for c in service.connections for t in c.tokens}
    for token, (reason, missed, top) in still.items():
        if reason == "no book here":
            continue
        stale_seen[token] = stale_seen.get(token, 0) + 1
        book = ours(processor, token)
        track = processor.tracks[token]
        mid = middle(book.best_bid, book.best_ask)
        rows["over a cent off" if mid is None or top is None or abs(mid - top) > CENT else "within a cent"] += 1
        way, since = how.get(token, ("?", now))
        rows[way] += 1
        ages.append(round((now - since) / 60))
        gaps.append(missed)
        conns[owner.get(token)] += 1
        kinds[firsts.get(token, "not a soccer first outcome")] += 1
        if track.minute is not None:
            rows[f"last change {min(9, int((now / 60 - track.minute) // 10)) * 10}+ min ago"] += 1
    if rows:
        say("  the ones that missed changes:", dict(rows), "subscribed minutes ago:", Counter(ages).most_common(8),
            "changes missed:", Counter(gaps).most_common(8), "per connection:", conns.most_common(5), dict(kinds))


async def watch(processor, stop):
    while not stop.is_set():
        now = time.time()
        for token in firsts:
            book = ours(processor, token)
            mid = None if book is None else middle(book.best_bid, book.best_ask)
            had = mids[token]
            if not had or had[-1][1] != mid:
                had.append((now, mid))
        await asyncio.sleep(1)


async def amain():
    processor = Processor(lane=0)
    events = Events()

    def fetch():
        universe = lanes.keep(measure.fetch_universe(1000, also=soccer.listings(datetime.now(UTC))), LANES, LANE)
        for info in universe.market_info.values():
            if info["kind"] == soccer.WINNERS and info["category"] and info["slug"] or info["kind"] in soccer.KINDS:
                firsts[info["tokens"][0]] = info["kind"]
        say(f"listed: {len(universe.tokens)} tokens, {len(firsts)} first outcomes of the five kinds")
        return universe

    service = service_module.CaptureService(Direct(processor), fetch, events=events)
    events.service = service
    stop = asyncio.Event()
    started = asyncio.Event()
    service.on_started = started.set
    running = asyncio.create_task(service.run(stop))
    await started.wait()
    began = time.time()
    say("every connection is open:", len(service.connections))
    watching = asyncio.create_task(cutter(service, stop))
    cutting.set()
    n = 0
    while time.time() - began < MINUTES * 60:
        due = began + FIRST_S + n * EVERY_S
        if due > began + MINUTES * 60:
            await asyncio.sleep(max(0, began + MINUTES * 60 - time.time()))
            break
        await asyncio.sleep(max(0, due - 60 - time.time()))
        cutting.clear()  # not while looking, nor in the minute before
        await asyncio.sleep(60)
        n += 1
        await check(service, processor, f"look {n}")
        cutting.set()
        say("  cuts so far:", sum(cuts.values()), "on", len(cuts), "connections")
        say("  closes so far:", dict(events.closes), "numbers:", dict(processor.seq), "missing:", processor.missing, "levels:", dict(processor.levels))
    cutting.clear()
    await asyncio.sleep(60)
    await check(service, processor, "last look")
    ended = time.time()
    stop.set()
    await asyncio.gather(running, watching, return_exceptions=True)
    summary = processor.summary()
    say("best prices:", {k: v for k, v in summary.items() if "best" in k or "match" in k or "check" in k})
    return began, ended


def compare(began, ended):
    say("waiting for the history")
    time.sleep(330)
    begin, end = int(began + 300) // 60 * 60, int(ended) // 60 * 60
    tokens = [t for t in firsts if mids.get(t)]

    def looks(token):
        time.sleep(prices.PAUSE_S)
        for _ in range(3):
            try:
                found = measure.http_get_json(
                    prices.HISTORY_URL, {"token_id": token, "start": begin, "end": end, "bucket_seconds": 60}
                )
                return sorted(
                    (p["timestamp"], round(float(p["price"]) * 1_000_000))
                    for p in found.get("data") or []
                    if p["resolution_seconds"] == 60
                )
            except Exception as error:  # noqa: BLE001
                failed[type(error).__name__] += 1
                time.sleep(5)
        return []

    failed = Counter()
    with ThreadPoolExecutor(prices.AT_ONCE) as pool:
        got = dict(zip(tokens, pool.map(looks, tokens), strict=True))
    total, odd_kinds, lengths, per_book = Counter(), Counter(), [], Counter()
    odd_age, odd_same, verdict = Counter(), Counter(), Counter()
    quiet = 0
    for token, points in got.items():
        had = mids[token]
        times = [t for t, _ in had]
        quiet += len(had) == 1
        run = 0
        before = None
        for ts, theirs in points:
            at = ts + prices.LOOK_S + 0.5
            i = bisect_right(times, at) - 1
            if i < 0 or had[i][1] is None:
                total["no book then"] += 1
                before = theirs
                continue
            total["looks"] += 1
            if abs(had[i][1] - theirs) <= CENT:
                total["within a cent"] += 1
                lengths += [run] if run else []
                run = 0
                before = theirs
                continue
            near = [m for n, (t, m) in enumerate(had) if m is not None and t <= at + 60 and (had[n + 1][0] if n + 1 < len(had) else 1e12) >= at - 60]
            if any(abs(m - theirs) <= CENT for m in near):
                total["a moment away"] += 1
                lengths += [run] if run else []
                run = 0
            else:
                total["odd"] += 1
                run += 1
                per_book[token] += 1
                odd_kinds[firsts[token]] += 1
                odd_age[min(9, int((at - had[i][0]) // 600)) * 10] += 1
                odd_same["the look before had that price too" if before is not None and abs(before - theirs) <= 1 else "a new price"] += 1
                for t, top in fresh_tops[token]:
                    if abs(t - at) <= 40 and top is not None:
                        verdict["new book: like theirs" if abs(top - theirs) <= CENT else "new book: like ours" if abs(top - had[i][1]) <= CENT else "new book: like neither"] += 1
            before = theirs
        lengths += [run] if run else []
    say("history asked for", len(got), "books, failed:", dict(failed), "books that never changed here:", quiet)
    say(dict(total))
    say("odd ones:", dict(odd_kinds), "on", len(per_book), "books; most on one:", [n for _, n in per_book.most_common(12)])
    say("  looks in a row:", Counter(lengths).most_common(12), "longest:", max(lengths, default=0))
    say("  our book had last changed (minutes before):", sorted(odd_age.items()), dict(odd_same))
    say("  a new book from that minute:", dict(verdict))
    say("  books that had missed changes in a check:", len(stale_seen), "of them odd here:", sum(t in per_book for t in stale_seen))


if __name__ == "__main__":
    run_loop(amain())

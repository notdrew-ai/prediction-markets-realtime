"""Scratch: does the market channel report every result, and before Gamma's listing drops the market?

Subscribes to every market capture follows, without ever unsubscribing one, for some minutes.
Meanwhile it asks Gamma every 20 s which markets closed last. At the end it asks for every
followed market by id which ones are closed, and compares. Prints counts and timings only.
"""

from __future__ import annotations

import asyncio
import collections
import json
import statistics
import sys
import threading
import time
from datetime import UTC, datetime

import orjson

from pmrt import measure
from pmrt.capture.__main__ import SOCCER_MATCH_WINNERS
from pmrt.capture.frames import DATA, Record
from pmrt.capture.service import CaptureService

URL = f"{measure.GAMMA_URL}{measure.MARKETS_PATH}"


def get(**params):
    return measure.http_get_json(URL, params)


def when(text):
    """Gamma's closedTime, "2025-01-02 03:04:05+00", as a Unix time."""
    if not text:
        return None
    text = text.replace(" ", "T")
    if text.endswith("+00"):
        text += ":00"
    try:
        at = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    return (at if at.tzinfo else at.replace(tzinfo=UTC)).timestamp()


def prices(market):
    try:
        return [float(p) for p in json.loads(market.get("outcomePrices") or "[]")]
    except (TypeError, ValueError):
        return None


def shape(market):
    p = prices(market)
    if p is None or not p:
        told = "no prices"
    elif sorted(p) == [0.0, 1.0]:
        told = "0 and 1"
    elif p == [0.5, 0.5]:
        told = "0.5 and 0.5"
    else:
        told = "other"
    return f"uma={market.get('umaResolutionStatus')} auto={market.get('automaticallyResolved')} prices={told}"


def winner(market):
    p, tokens = prices(market), measure.market_tokens(market)
    if not p or len(p) != len(tokens) or sorted(p) != [0.0] * (len(p) - 1) + [1.0]:
        return None
    return tokens[p.index(1.0)]


def shapes():
    out = {}
    body = get(closed="true", order="closedTime", ascending="false", limit=100, volume_num_min=1000)
    markets = body["markets"]
    times = [when(m.get("closedTime")) for m in markets]
    out["latest_closed"] = {
        "returned": len(markets),
        "sorted_newest_first": all(a >= b for a, b in zip(times, times[1:]) if a and b),
        "newest_is_s_old": round(time.time() - max(t for t in times if t)),
        "oldest_is_s_old": round(time.time() - min(t for t in times if t)),
        "shapes": collections.Counter(shape(m) for m in markets).most_common(),
        "closedTime_looks_like": markets[0].get("closedTime"),
        "fields": sorted(k for k in markets[0] if "clos" in k.lower() or "resol" in k.lower() or "uma" in k.lower()),
    }
    ids = [m["id"] for m in markets]
    out["asked_by_id"] = {
        "asked": len(ids),
        "closed_true": len(get(id=ids, closed="true", limit=100)["markets"]),
        "closed_false": len(get(id=ids, closed="false", limit=100)["markets"]),
        "closed_any": len(get(id=ids, closed="any", limit=100)["markets"]),
    }
    body = get(closed="true", order="closedTime", ascending="false", limit=100, **SOCCER_MATCH_WINNERS)
    markets = body["markets"]
    out["latest_soccer_match_winners"] = {
        "returned": len(markets),
        "oldest_is_h_old": round((time.time() - min(when(m["closedTime"]) or 0 for m in markets)) / 3600, 1),
        "shapes": collections.Counter(shape(m) for m in markets).most_common(),
        "with_a_winner": sum(winner(m) is not None for m in markets),
        "hours_from_scheduled_end_to_closed": spread(
            [(when(m["closedTime"]) - when(m["endDate"])) / 3600 for m in markets if m.get("endDate")]
        ),
    }
    # Some that were decided long ago, for a test with known answers
    body = get(
        closed="true", limit=100, volume_num_min=100000, end_date_min="2025-05-01T00:00:00Z",
        end_date_max="2025-05-20T00:00:00Z", **SOCCER_MATCH_WINNERS,
    )
    out["old_soccer"] = [
        [m["id"], m.get("question"), m.get("outcomes"), m.get("outcomePrices"), m.get("closedTime"), m.get("conditionId")]
        for m in body["markets"][:4]
    ]
    return out


def spread(values):
    values = sorted(v for v in values if v is not None)
    if not values:
        return {}
    at = lambda q: round(values[min(len(values) - 1, int(q * len(values)))], 1)  # noqa: E731
    return {"n": len(values), "min": round(values[0], 1), "p10": at(0.1), "p50": at(0.5), "p90": at(0.9), "p99": at(0.99),
            "max": round(values[-1], 1), "mean": round(statistics.fmean(values), 1)}


class Events:
    """A sink that keeps only the resolution events."""

    def __init__(self):
        self.seen = {}  # market id -> (receive time, event time, winning token)
        self.times = collections.Counter()  # how often each came
        self.records = 0

    def send(self, record: Record):
        self.records += 1
        if record.kind != DATA or b'"market_resolved"' not in record.payload:
            return
        body = orjson.loads(record.payload)
        for event in body if isinstance(body, list) else [body]:
            if event.get("event_type") == "market_resolved":
                market = str(event.get("id"))
                self.times[market] += 1
                self.seen.setdefault(
                    market, (record.recv_ns / 1e9, int(event.get("timestamp") or 0) / 1000, event.get("winning_asset_id"))
                )

    def end_round(self):
        return None

    def poll(self):
        return None

    def flush(self, timeout_s):
        return 0

    def stats(self):
        return {}


async def watch(minutes):
    universe = measure.fetch_universe(1000, also=(SOCCER_MATCH_WINNERS,))
    followed = set(universe.market_info)
    soccer = {i for i, m in universe.market_info.items() if (m["question"] or "").startswith("Will ") and " win on 20" in (m["question"] or "")}
    events, stop, closed_seen = Events(), asyncio.Event(), {}
    done = threading.Event()

    def look():
        while not done.is_set():
            try:
                body = get(closed="true", order="closedTime", ascending="false", limit=100)
                now = time.time()
                for m in body["markets"]:
                    closed_seen.setdefault(str(m["id"]), now)
            except Exception as exc:  # noqa: BLE001
                print("look failed", repr(exc)[:100], file=sys.stderr)
            done.wait(20)

    threading.Thread(target=look, daemon=True).start()
    started = {}

    def on_started():
        started["at"] = time.time()
        asyncio.get_running_loop().call_later(minutes * 60, stop.set)

    service = CaptureService(events, lambda: universe, refresh_s=1e8, on_started=on_started)
    await service.run(stop)
    ended = time.time()
    done.set()
    time.sleep(60)  # let the listing catch up with the last ones
    closed, ids = {}, sorted(followed)
    for at in range(0, len(ids), 100):
        for m in get(id=ids[at : at + 100], closed="true", limit=100)["markets"]:
            closed[str(m["id"])] = m
        time.sleep(0.1)
    begin = started["at"]
    truth = {i: m for i, m in closed.items() if begin <= (when(m.get("closedTime")) or 0) <= ended}
    told, missed = [], []
    for i, m in truth.items():
        (told if i in events.seen else missed).append(i)
    lag = lambda i: events.seen[i][0] - when(truth[i]["closedTime"])  # noqa: E731
    first = {i: closed_seen[i] - when(truth[i]["closedTime"]) for i in truth if i in closed_seen}
    late = [events.seen[i][0] - closed_seen[i] for i in told if i in closed_seen]
    agree = collections.Counter(
        "no winner in the listing" if winner(truth[i]) is None else str(winner(truth[i]) == events.seen[i][2]) for i in told
    )
    return {
        "minutes": round((ended - begin) / 60, 1),
        "followed": len(followed),
        "connections": len(service.connections),
        "closes": dict(sum((collections.Counter(c.closes) for c in service.connections), collections.Counter())),
        "closed_by_the_listing": len(truth),
        "with_an_event": len(told),
        "without_an_event": len(missed),
        "without_an_event_shapes": collections.Counter(shape(truth[i]) for i in missed).most_common(),
        "with_an_event_shapes": collections.Counter(shape(truth[i]) for i in told).most_common(),
        "events_for_markets_not_closed": len(set(events.seen) - set(closed)),
        "events_a_market": collections.Counter(events.times.values()).most_common(),
        "same_winner": agree,
        "seconds_from_closed_to_the_event": spread([lag(i) for i in told]),
        "seconds_from_closed_to_the_listing": spread(list(first.values())),
        "seconds_the_event_came_after_the_listing": spread(late),
        "listing_first_pct": round(100 * sum(x > 0 for x in late) / max(1, len(late)), 1),
        "a_listing_every_300s_would_unsubscribe_before_the_event_pct": round(
            100 * statistics.fmean([min(1.0, max(0.0, x / 300)) for x in late]) if late else 0, 2
        ),
        "soccer": {
            "followed": len(soccer),
            "closed_by_the_listing": len(soccer & set(truth)),
            "with_an_event": len(soccer & set(told)),
        },
    }


def more():
    """Every kind of closed market among the last few thousand: status fields and prices, counted."""
    out = {}
    for name, filters in {"volume over 1000": {"volume_num_min": 1000}, "soccer match winners": SOCCER_MATCH_WINNERS}.items():
        kinds, odd, cursor, n = collections.Counter(), collections.defaultdict(list), None, 0
        oldest = None
        for _ in range(40):
            page = {} if cursor is None else {"after_cursor": cursor}
            body = get(closed="true", order="closedTime", ascending="false", limit=100, **filters, **page)
            for m in body["markets"]:
                n += 1
                p = prices(m)
                kind = json.dumps([m.get("resolutionStatus"), m.get("umaResolutionStatuses") and len(m["umaResolutionStatuses"]) > 2,
                                   m.get("resolutionMechanism"), m.get("fallbackResolutionType"), m.get("resolvedBy") is not None,
                                   m.get("acceptingOrders"), m.get("active"), m.get("archived"), shape(m)])
                kinds[kind] += 1
                if sorted(p or []) != [0.0, 1.0] and len(odd[kind]) < 6:
                    odd[kind].append([m.get("outcomePrices"), m.get("closedTime"), m.get("endDate"), m.get("volumeNum") and round(m["volumeNum"])])
                oldest = when(m.get("closedTime")) or oldest
            cursor = body.get("next_cursor")
            if not cursor:
                break
            time.sleep(0.1)
        out[name] = {"markets": n, "back_to_h_ago": round((time.time() - oldest) / 3600, 1), "kinds": kinds.most_common(), "odd": odd}
    end = get(closed="true", limit=100, order="volumeNum", ascending="false", end_date_min="2025-05-01T00:00:00Z", end_date_max="2025-06-05T00:00:00Z", tag_id=100350)
    out["old"] = [[m["id"], m.get("question"), m.get("outcomes"), m.get("outcomePrices"), m.get("closedTime"), m.get("conditionId"), m.get("resolutionStatus"), m.get("umaResolutionStatus")] for m in end["markets"][:8]]
    return out


def first_sight(minutes):
    """Is what a market paid already final when the listing first shows it closed?"""
    first, began = {}, time.time()
    known = {str(m["id"]) for m in get(closed="true", order="closedTime", ascending="false", limit=100)["markets"]}
    while time.time() - began < minutes * 60:
        body = get(closed="true", order="closedTime", ascending="false", limit=100)
        now = time.time()
        for m in body["markets"]:
            i = str(m["id"])
            if i not in known and i not in first:
                first[i] = (now, m)
        time.sleep(10)
    time.sleep(120)
    last, ids = {}, sorted(first)
    for at in range(0, len(ids), 100):
        for m in get(id=ids[at : at + 100], closed="any", limit=100)["markets"]:
            last[str(m["id"])] = m
    same = [i for i in ids if i in last and prices(first[i][1]) == prices(last[i])]
    return {
        "minutes": minutes,
        "closed_meanwhile": len(first),
        "same_prices_at_the_end": len(same),
        "changed": [[first[i][1].get("outcomePrices"), last.get(i, {}).get("outcomePrices"), shape(first[i][1])] for i in ids if i not in same][:20],
        "shapes_at_first_sight": collections.Counter(f"{m.get('resolutionStatus')} {shape(m)}" for _, m in first.values()).most_common(),
        "seconds_from_closed_to_first_sight": spread([t - when(m.get("closedTime")) for t, m in first.values() if m.get("closedTime")]),
    }


if __name__ == "__main__":
    found, cursor = [], None
    for _ in range(8):
        page = {} if cursor is None else {"after_cursor": cursor}
        body = get(closed="true", limit=100, order="volumeNum", ascending="false", end_date_min="2025-05-01T00:00:00Z",
                   end_date_max="2025-07-15T00:00:00Z", tag_id=100350, **page)
        cursor = body.get("next_cursor")
        for m in body["markets"]:
            if prices(m) == [1.0, 0.0] or (prices(m) and sorted(prices(m)) != [0.0, 1.0]):
                found.append([m["id"], m.get("question"), m.get("outcomes"), m.get("outcomePrices"), m.get("closedTime"), m.get("conditionId"), m.get("umaResolutionStatus"), m.get("resolutionStatus")])
        if not cursor:
            break
    print(json.dumps(found[:14], indent=1), flush=True)
    called_off = []
    cursor = None
    for _ in range(60):
        page = {} if cursor is None else {"after_cursor": cursor}
        body = get(closed="true", limit=100, order="closedTime", ascending="false", **SOCCER_MATCH_WINNERS, **page)
        cursor = body.get("next_cursor")
        for m in body["markets"]:
            if prices(m) and sorted(prices(m)) != [0.0, 1.0]:
                called_off.append([m["id"], m.get("question"), m.get("outcomePrices"), m.get("closedTime"), m.get("conditionId"), m.get("umaResolutionStatus"), m.get("resolutionStatus"), m.get("fallbackResolutionType")])
        if not cursor:
            break
    print(json.dumps(called_off[-12:], indent=1), flush=True)

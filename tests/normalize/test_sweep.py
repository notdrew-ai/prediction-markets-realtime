"""With hundreds of tokens, a boundary's rows come out over seconds of the stream, not at once."""

from __future__ import annotations

from collections import Counter

import orjson

from pmrt.capture.frames import CONTROL, DATA
from pmrt.normalize.processor import SETTLED_MS, SWEEP_AT_ONCE, SWEEP_MS, Processor

from .test_books import change
from .test_derived import HOUR, NS, S, collect, message, of, snap, trade

TOKENS = [f"t{i:03}" for i in range(500)]
SETTLED = HOUR + 5 * S  # the hour, once the lateness has passed: the sweep begins


def with_books(emit, lateness_ms: int = 5 * S) -> Processor:
    """500 books, half on each of two connections, a minute before the hour."""
    p = Processor(emit, lateness_ms=lateness_ms)
    for i, token in enumerate(TOKENS):
        p.record(f"c{i % 2}", DATA, snap(token, HOUR - 60 * S), (HOUR - 60 * S) * NS)
    p.record("clock", DATA, trade("?", HOUR - 1 * S, "0.4", "1"), (HOUR - 1 * S) * NS)
    return p


def tick(p: Processor, ts: int) -> None:
    """Something happens elsewhere, which moves the clock to ``ts``."""
    p.record("clock", DATA, trade("?", ts, "0.4", "1"), ts * NS)


def on_the_hour(rows, kind="liquidity_1h") -> Counter:
    return Counter(row["asset_id"] for row in of(rows, kind) if row.get("at", HOUR) == HOUR)


def test_the_rows_come_out_evenly_and_each_once():
    rows, emit = collect()
    p = with_books(emit)
    tick(p, SETTLED)
    assert len(on_the_hour(rows)) == SWEEP_AT_ONCE  # the first ones at once
    seen = []
    for ts in range(SETTLED + 1 * S, SETTLED + SWEEP_MS + 1, 1 * S):
        before = len(on_the_hour(rows))
        tick(p, ts)
        seen.append(len(on_the_hour(rows)) - before)
    assert max(seen) == len(TOKENS) * S // SWEEP_MS  # a second's share, never a pile
    for kind in ("liquidity_1h", "book_15m", "depth_1m"):
        assert on_the_hour(rows, kind) == dict.fromkeys(TOKENS, 1), kind


def test_the_service_waits_until_the_slow_half_minute_is_over():
    rows, emit = collect()
    p = with_books(emit, SETTLED_MS)
    tick(p, HOUR + 34 * S)
    assert not on_the_hour(rows)
    for ts in range(HOUR + 35 * S, HOUR + 60 * S, 1 * S):
        tick(p, ts)
    for kind in ("liquidity_1h", "book_15m", "depth_1m"):  # and is done before the next minute ends
        assert on_the_hour(rows, kind) == dict.fromkeys(TOKENS, 1), kind


def test_a_token_that_changes_before_its_turn_gets_its_row_first():
    rows, emit = collect()
    p = with_books(emit)
    tick(p, SETTLED)
    last = TOKENS[-1]
    assert last not in on_the_hour(rows)
    changed = message(SETTLED + 1 * S, change(last, 11, "BUY", "0.41", "7", "0.41", "0.42"))
    p.record("c1", DATA, changed, (SETTLED + 1 * S) * NS)
    row = next(r for r in of(rows, "liquidity_1h") if r["asset_id"] == last)
    assert row["bid"] == 400_000  # the book on the hour, not the one since
    tick(p, SETTLED + SWEEP_MS)
    assert on_the_hour(rows) == dict.fromkeys(TOKENS, 1)


def test_a_connection_that_closes_during_the_sweep_was_live_on_the_hour():
    rows, emit = collect()
    p = with_books(emit)
    for conn in ("c0", "c1"):
        p.record(conn, DATA, b'{"event_type":"new_market"}', HOUR * NS)  # both deliver on the hour
    tick(p, SETTLED)
    for n, event in enumerate(("closed", "connected", "subscribed")):  # and is back at once
        p.record("c1", CONTROL, orjson.dumps({"event": event}), (SETTLED + (1 + n) * S) * NS)
    tick(p, SETTLED + SWEEP_MS)
    assert on_the_hour(rows) == dict.fromkeys(TOKENS, 1)
    assert all(row["synced"] for row in of(rows, "liquidity_1h"))


def test_a_connection_that_closes_before_the_sweep_was_live_on_the_hour():
    rows, emit = collect()
    p = with_books(emit, SETTLED_MS)
    for conn in ("c0", "c1"):
        p.record(conn, DATA, b'{"event_type":"new_market"}', HOUR * NS)
    for n, event in enumerate(("closed", "connected", "subscribed")):  # and is back with every book
        p.record("c1", CONTROL, orjson.dumps({"event": event}), (HOUR + (10 + n) * S) * NS)
    for token in TOKENS[1::2]:
        p.record("c1", DATA, snap(token, HOUR + 14 * S), (HOUR + 14 * S) * NS)
    for ts in range(HOUR + 15 * S, HOUR + 60 * S, 1 * S):
        tick(p, ts)
    assert on_the_hour(rows) == dict.fromkeys(TOKENS, 1)
    assert all(row["synced"] for row in of(rows, "liquidity_1h"))


def test_a_connection_that_died_before_the_hour_was_not_live_on_it():
    rows, emit = collect()
    p = with_books(emit, SETTLED_MS)
    p.record("c0", DATA, b'{"event_type":"new_market"}', HOUR * NS)
    closed = {"event": "closed", "last_recv_ns": (HOUR - 10 * S) * NS}  # which capture noticed after it
    p.record("c1", CONTROL, orjson.dumps(closed), (HOUR + 20 * S) * NS)
    for ts in range(HOUR + 21 * S, HOUR + 60 * S, 1 * S):
        tick(p, ts)
    assert on_the_hour(rows) == dict.fromkeys(TOKENS, 1)
    live = {row["asset_id"] for row in of(rows, "liquidity_1h") if row["synced"]}
    assert live == set(TOKENS[::2])


def test_a_restart_during_the_sweep_goes_on_with_it():
    rows, emit = collect()
    p = with_books(emit)
    tick(p, SETTLED)
    tick(p, SETTLED + 7 * S)
    saved = orjson.loads(orjson.dumps(p.state(), option=orjson.OPT_NON_STR_KEYS))
    assert SWEEP_AT_ONCE < len(on_the_hour(rows)) < len(TOKENS)
    after = Processor(emit, lateness_ms=5 * S)
    after.restore(saved)
    for ts in range(SETTLED + 8 * S, SETTLED + SWEEP_MS + 1, 4 * S):
        tick(after, ts)
    assert on_the_hour(rows) == dict.fromkeys(TOKENS, 1)


def test_a_sweep_that_a_silent_feed_cut_short_is_made_up_for():
    rows, emit = collect()
    p = with_books(emit)
    tick(p, SETTLED + 55 * S)  # nothing for most of a minute, then the next sweep 5 seconds later
    tick(p, SETTLED + 60 * S)
    tick(p, SETTLED + 60 * S + SWEEP_MS)
    for kind in ("liquidity_1h", "book_15m", "depth_1m"):
        assert on_the_hour(rows, kind) == dict.fromkeys(TOKENS, 1), kind

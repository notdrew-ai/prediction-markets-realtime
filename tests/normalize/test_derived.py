"""Derived events: exact minute and quarter-hour rows, stable ids, gaps, lifecycle."""

from __future__ import annotations

import orjson

from pmrt.capture.frames import CONTROL, DATA
from pmrt.normalize import derived
from pmrt.normalize.processor import Processor

from .test_books import EPOCH, change, snapshot

S = 1_000  # one second in ms


def collect():
    rows: list[tuple[str, dict]] = []
    return rows, (lambda kind, row: rows.append((kind, row)))


def message(ts, *changes):
    return orjson.dumps(
        {"event_type": "price_change", "market": "m", "timestamp": str(ts), "price_changes": list(changes)}
    )


def snap(asset, ts, **kw):
    return orjson.dumps([{**snapshot(asset, **kw), "timestamp": str(ts)}])


def of(rows, kind):
    return [row for k, row in rows if k == kind]


def test_depth_row_is_the_book_at_the_end_of_its_minute():
    rows, emit = collect()
    p = Processor(emit)
    p.record("c0", DATA, snap("a", 1 * S))
    p.record("c0", DATA, message(30 * S, change("a", 11, "BUY", "0.41", "7", "0.41", "0.42")))
    # The first change of minute 1 closes minute 0 before it's applied.
    p.record("c0", DATA, message(70 * S, change("a", 12, "BUY", "0.41", "0", "0.4", "0.42")))
    depth = of(rows, "depth_1m")
    assert len(depth) == 1
    assert depth[0]["minute"] == 0
    assert (depth[0]["bid"], depth[0]["bid_size"], depth[0]["ask"]) == (410_000, 7.0, 420_000)
    assert depth[0]["mid"] == 415_000 and depth[0]["spread"] == 10_000
    # within 1 cent of the 0.415 mid: the 0.41 bid (7) and the 0.42 ask (80)
    assert (depth[0]["bid_depth_1c"], depth[0]["ask_depth_1c"]) == (7.0, 80.0)
    assert depth[0]["bid_depth_5c"] == 7.0 + 100 + 50  # 0.41, 0.40 and 0.39
    assert round(depth[0]["ask_notional_5c"], 2) == round(0.42 * 80, 2)
    p.finish()
    assert [row["minute"] for row in of(rows, "depth_1m")] == [0, 60 * S]


def test_sweep_writes_quiet_tokens_once_the_minute_has_settled():
    rows, emit = collect()
    p = Processor(emit, lateness_ms=5 * S)
    p.record("c0", DATA, snap("a", 1 * S) + b"")
    p.record("c0", DATA, snap("b", 1 * S))
    p.record("c0", DATA, message(20 * S, change("b", 11, "BUY", "0.41", "1", "0.41", "0.42")))
    p.record("c0", DATA, message(62 * S, change("a", 11, "BUY", "0.38", "1", "0.4", "0.42")))
    assert sorted(row["asset_id"] for row in of(rows, "depth_1m")) == ["a"]  # b's minute not settled yet
    p.record("c0", DATA, message(66 * S, change("a", 12, "BUY", "0.38", "2", "0.4", "0.42")))
    depth = of(rows, "depth_1m")
    assert sorted(row["asset_id"] for row in depth) == ["a", "b"]
    assert all(row["minute"] == 0 for row in depth)


def test_quarter_hour_books_for_active_and_quiet_tokens():
    rows, emit = collect()
    p = Processor(emit, lateness_ms=5 * S)
    p.record("c0", DATA, snap("a", 10 * S))
    p.record("c0", DATA, snap("b", 10 * S))
    q1 = derived.QUARTER_MS
    p.record("c0", DATA, message(q1 + 1 * S, change("a", 11, "BUY", "0.41", "3", "0.41", "0.42")))
    books = of(rows, "book_15m")
    assert [(row["asset_id"], row["at"]) for row in books] == [("a", q1)]
    assert books[0]["bids"][0] == [400_000, 100.0]  # the book as it was at the boundary
    p.record("c0", DATA, message(q1 + 6 * S, change("a", 12, "BUY", "0.41", "4", "0.41", "0.42")))
    assert sorted((row["asset_id"], row["at"]) for row in of(rows, "book_15m")) == [("a", q1), ("b", q1)]


def test_ids_are_stable_across_a_replay():
    def run():
        rows, emit = collect()
        p = Processor(emit)
        p.record("c0", DATA, snap("a", 1 * S))
        p.record("c0", DATA, message(2 * S, change("a", 11, "BUY", "0.41", "7", "0.41", "0.42")))
        p.record(
            "c0",
            DATA,
            orjson.dumps(
                {
                    "event_type": "last_trade_price",
                    "asset_id": "a",
                    "market": "m",
                    "price": "0.41",
                    "size": "10",
                    "side": "BUY",
                    "timestamp": str(3 * S),
                    "transaction_hash": "0xabc",
                }
            ),
        )
        p.finish()
        return [row["id"] for _, row in rows]

    first, second = run(), run()
    assert first == second and len(set(first)) == len(first) == 3


def test_seq_and_session_gaps_are_published():
    rows, emit = collect()
    p = Processor(emit)
    p.record("c0", DATA, snap("a", 1 * S))
    p.record("c0", DATA, message(2 * S, change("a", 14, "BUY", "0.38", "1", "0.4", "0.42")))
    p.record(
        "c0",
        CONTROL,
        orjson.dumps({"event": "closed", "reason": "1001 server shutting down"}),
        10_000_000_000,
    )
    p.record("c0", CONTROL, orjson.dumps({"event": "connected"}), 11_000_000_000)
    p.record("c0", CONTROL, orjson.dumps({"event": "subscribed"}), 12_500_000_000)
    gaps = of(rows, "gap")
    assert gaps[0] | {"id": None} == {
        "id": None,
        "kind": "seq",
        "market": "m",
        "asset_id": "a",
        "epoch": EPOCH,
        "first_missing_seq": 11,
        "last_missing_seq": 13,
        "missing": 3,
        "ts": 2 * S,
    }
    assert gaps[1]["kind"] == "session" and gaps[1]["seconds"] == 2.5
    assert gaps[1]["reason"] == "1001 server shutting down"


def test_lifecycle_events_are_kept_once():
    rows, emit = collect()
    p = Processor(emit)
    new_market = {"event_type": "new_market", "id": "m9", "market": "0xm9", "slug": "s", "timestamp": "1"}
    for conn in ("c0", "c1", "c2"):  # broadcast to every connection
        p.record(conn, DATA, orjson.dumps(new_market))
    p.record(
        "c0",
        DATA,
        orjson.dumps({"event_type": "market_resolved", "market": "0xm9", "winning_outcome": "Yes"}),
    )
    p.record(
        "c0",
        DATA,
        orjson.dumps(
            {"event_type": "tick_size_change", "asset_id": "a", "market": "m", "new_tick_size": "0.001"}
        ),
    )
    kinds = [row["kind"] for row in of(rows, "lifecycle")]
    assert kinds == ["new_market", "market_resolved", "tick_size_change"]


def test_old_snapshot_timestamps_dont_backfill_rows():
    rows, emit = collect()
    p = Processor(emit)
    now = 10 * derived.QUARTER_MS + 30 * S
    hours_ago = now - 7 * 3_600 * S
    # A quiet token's book: its own timestamp is 7 hours old, but it's received now.
    p.record("c0", DATA, orjson.dumps([{**snapshot("a"), "timestamp": str(hours_ago)}]), now * 1_000_000)
    p.record("c0", DATA, message(now + 2 * S, change("a", 11, "BUY", "0.41", "7", "0.41", "0.42")))
    assert of(rows, "book_15m") == []
    assert of(rows, "depth_1m") == []
    p.finish()
    assert [row["minute"] for row in of(rows, "depth_1m")] == [(now // derived.MINUTE_MS) * derived.MINUTE_MS]


def test_finish_writes_boundary_books_the_sweep_could_not():
    # c1's later event moves the clock past the boundary before c0's snapshot is read
    # (two partitions, read in either order), so no sweep sees token "a" at 15:00.
    rows, emit = collect()
    p = Processor(emit, lateness_ms=5 * S)
    boundary = derived.QUARTER_MS
    p.record("c1", DATA, snap("b", boundary - 60 * S), (boundary - 59 * S) * 1_000_000)
    p.record("c1", DATA, message(boundary + 70 * S, change("b", 11, "BUY", "0.41", "1", "0.41", "0.42")))
    p.record("c0", DATA, snap("a", boundary - 58 * S), (boundary - 58 * S) * 1_000_000)
    assert [r["asset_id"] for r in of(rows, "book_15m")] == ["b"]
    p.finish()
    books = {r["asset_id"]: r for r in of(rows, "book_15m")}
    assert set(books) == {"a", "b"} and books["a"]["at"] == boundary
    assert books["a"]["bids"][0] == [400_000, 100.0]


def test_trade_ids_follow_the_raw_record_not_the_content():
    rows, emit = collect()
    p = Processor(emit)
    fill = orjson.dumps(
        [
            {
                "event_type": "last_trade_price",
                "market": "m",
                "asset_id": "a",
                "price": "0.5",
                "size": "5",
                "side": "BUY",
                "timestamp": "1000",
            },
        ]
        * 2
    )
    p.record("c0", DATA, fill, position="s1:7")
    trades = of(rows, "trade")
    assert len({t["id"] for t in trades}) == 2  # same content, two places in the frame
    assert trades[0]["id"] == derived.trade(orjson.loads(fill)[0], 500_000, 5.0, 1000, "s1:7/0")["id"]


def test_a_session_that_ends_without_a_close_is_a_gap_from_its_last_record():
    rows, emit = collect()
    p = Processor(emit)
    p.record("c0", CONTROL, orjson.dumps({"event": "connected"}), 1_000_000_000)
    p.record("c0", CONTROL, orjson.dumps({"event": "subscribed"}), 1_100_000_000)
    p.record("c0", DATA, snap("a", 2 * S), 2_000_000_000)
    p.record("c0", DATA, message(3 * S, change("a", 11, "BUY", "0.41", "1", "0.41", "0.42")), 3_000_000_000)
    # capture was killed: the next thing on c0 is a new session
    p.record("c0", CONTROL, orjson.dumps({"event": "connected"}), 9_000_000_000)
    p.record("c0", CONTROL, orjson.dumps({"event": "subscribed"}), 9_500_000_000)
    [gap] = of(rows, "gap")
    assert (gap["kind"], gap["from_ns"], gap["to_ns"], gap["seconds"]) == (
        "session",
        3_000_000_000,
        9_500_000_000,
        6.5,
    )
    assert gap["reason"] == "capture stopped abruptly"
    assert p.counts["sessions_ended_without_close"] == 1

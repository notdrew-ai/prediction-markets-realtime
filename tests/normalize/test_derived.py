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


def test_a_late_change_counts_in_the_minute_its_book_is_in_already():
    rows, emit = collect()
    p = Processor(emit, lateness_ms=5 * S)
    p.record("c0", DATA, snap("a", 1 * S))
    p.record("c0", DATA, message(61 * S, change("a", 11, "BUY", "0.41", "7", "0.41", "0.42")))
    p.record("c0", DATA, message(59 * S, change("a", 12, "BUY", "0.41", "9", "0.41", "0.42")))
    p.record("c0", DATA, trade("b", 126 * S, "0.5", "1"))  # minute 1 has settled
    assert [(r["minute"], r["bid_size"]) for r in of(rows, "depth_1m")] == [(0, 100.0), (60 * S, 9.0)]
    # Later still: the row is written again, with the change in it
    p.record("c0", DATA, message(58 * S, change("a", 13, "BUY", "0.41", "5", "0.41", "0.42")))
    p.finish()
    assert [(r["minute"], r["bid_size"]) for r in of(rows, "depth_1m")][2:] == [(60 * S, 5.0)]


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


HOUR = derived.QUARTERS_AN_HOUR * derived.QUARTER_MS
NS = 1_000_000  # nanoseconds in a millisecond


def trade(asset, ts, price, size):
    return orjson.dumps(
        {
            "event_type": "last_trade_price",
            "asset_id": asset,
            "market": "m",
            "price": price,
            "size": size,
            "side": "BUY",
            "timestamp": str(ts),
        }
    )


def listed(*markets):
    """Capture's record of its listing: (first token, second token, last trade price)."""
    return orjson.dumps(
        {
            "event": "markets",
            "markets": [
                {"id": f"{a}/{b}", "tokens": [a, b], "last_trade_price": price} for a, b, price in markets
            ],
        }
    )


def test_an_hourly_row_for_every_token_with_its_trades_and_last_price():
    rows, emit = collect()
    p = Processor(emit, lateness_ms=5 * S)
    t = HOUR - 60 * S
    p.record("listing", CONTROL, listed(("quiet", "its other one", 0.33)), t * NS)
    p.record("c0", DATA, snap("a", t), t * NS)
    p.record("c0", DATA, snap("quiet", t), t * NS)
    for ts, price, size in ((t + 1 * S, "0.41", "10"), (t + 2 * S, "0.42", "5")):
        p.record("c0", DATA, trade("a", ts, price, size), ts * NS)
    # The first trade of the next hour closes this one first, and counts in the next
    p.record("c0", DATA, trade("a", HOUR + 1 * S, "0.44", "2"), (HOUR + 1 * S) * NS)
    p.record("c0", DATA, trade("a", HOUR + 10 * S, "0.45", "1"), (HOUR + 10 * S) * NS)
    a, quiet = sorted(of(rows, "liquidity_1h"), key=lambda r: r["asset_id"])
    assert (a["asset_id"], a["at"], a["synced"]) == ("a", HOUR, True)
    assert (a["last_trade"], a["last_trade_ts"]) == (420_000, t + 2 * S)
    assert (a["trades"], a["volume"], a["volume_usd"]) == (2, 15.0, 6.2)
    assert (a["mid"], a["spread"], a["bid_depth_1c"]) == (410_000, 20_000, 100.0)
    # A token that didn't change or trade has one too, with the last price in the listing
    assert (quiet["asset_id"], quiet["at"], quiet["trades"]) == ("quiet", HOUR, 0)
    assert (quiet["last_trade"], quiet["last_trade_ts"]) == (330_000, None)
    p.record("c0", DATA, trade("a", 2 * HOUR + 10 * S, "0.46", "1"), (2 * HOUR + 10 * S) * NS)
    later = [r for r in of(rows, "liquidity_1h") if r["at"] == 2 * HOUR and r["asset_id"] == "a"]
    assert [(r["last_trade"], r["trades"], r["volume"]) for r in later] == [(450_000, 2, 3.0)]
    # Hourly rows are written on the hour only, books every quarter
    assert {r["at"] % HOUR for r in of(rows, "liquidity_1h")} == {0}
    assert len({r["at"] for r in of(rows, "book_15m") if r["asset_id"] == "a"}) == 5


def test_an_hourly_row_says_when_the_connection_was_down():
    def hour_row(closes_at=None, last_frame=HOUR - 5 * S):
        rows, emit = collect()
        p = Processor(emit, lateness_ms=5 * S)
        p.record("c0", DATA, snap("a", HOUR - 300 * S), (HOUR - 300 * S) * NS)
        p.record("c1", DATA, snap("b", HOUR - 300 * S), (HOUR - 300 * S) * NS)
        p.record(
            "c0",
            DATA,
            message(last_frame, change("a", 11, "BUY", "0.41", "7", "0.41", "0.42")),
            last_frame * NS,
        )
        if closes_at is not None:
            p.record("c0", CONTROL, orjson.dumps({"event": "closed", "reason": "1006"}), closes_at * NS)
        for ts in (HOUR - 10 * S, HOUR + 6 * S):  # another connection moves the clock on
            p.record("c1", DATA, trade("b", ts, "0.41", "1"), ts * NS)
        synced = {r["asset_id"]: r["synced"] for r in of(rows, "liquidity_1h")}
        assert synced["b"] is True
        return synced["a"]

    assert hour_row() is True
    assert hour_row(closes_at=HOUR - 2 * S) is False  # down on the hour
    assert hour_row(closes_at=HOUR + 2 * S) is True  # closed after it: the book was live
    assert hour_row(last_frame=HOUR - 120 * S) is False  # silent for two minutes, and never closed


def test_a_trade_is_the_last_one_for_both_of_the_markets_outcomes():
    rows, emit = collect()
    p = Processor(emit, lateness_ms=5 * S)
    last = lambda: [(p.tracks[t].last_trade, p.tracks[t].last_trade_ts) for t in ("yes", "no")]  # noqa: E731
    t = HOUR - 60 * S
    # The snapshots' own number is the same for both outcomes, in either one's terms: not used
    both = [{**snapshot(token), "last_trade_price": "0.58"} for token in ("yes", "no")]
    p.record("c0", DATA, orjson.dumps(both), t * NS)
    assert last() == [(None, None)] * 2
    p.record("listing", CONTROL, listed(("yes", "no", 0.42)), t * NS)  # in the first outcome's terms
    assert last() == [(420_000, None), (580_000, None)]
    p.record("c0", DATA, trade("no", t + 1 * S, "0.6", "10"), (t + 1 * S) * NS)
    assert last() == [(400_000, t + 1 * S), (600_000, t + 1 * S)]
    p.record(
        "listing", CONTROL, listed(("yes", "no", 0.42)), t * NS
    )  # listed again: a trade seen counts more
    assert last() == [(400_000, t + 1 * S), (600_000, t + 1 * S)]
    # The next hour's first trade closes this hour for both; it counts for the token it was in
    p.record("c0", DATA, trade("yes", HOUR + 1 * S, "0.3", "2"), (HOUR + 1 * S) * NS)
    yes, no = sorted(of(rows, "liquidity_1h"), key=lambda r: r["asset_id"], reverse=True)
    assert (yes["last_trade"], yes["trades"], no["last_trade"], no["trades"]) == (400_000, 0, 600_000, 1)
    assert last() == [(300_000, HOUR + 1 * S), (700_000, HOUR + 1 * S)]


def test_a_listed_price_waits_for_the_tokens_first_snapshot_and_goes_with_its_market():
    p = Processor()
    p.record(
        "listing", CONTROL, listed(("yes", "no", 0.42), ("new", "none", None), ("x", "y", 0)), 1 * S * NS
    )
    for token in ("yes", "no", "new", "none", "x"):
        p.record("c0", DATA, snap(token, 2 * S), 2 * S * NS)
    prices = {token: track.last_trade for token, track in p.tracks.items()}
    assert prices == {"yes": 420_000, "no": 580_000, "new": None, "none": None, "x": None}
    p.record("c0", CONTROL, orjson.dumps({"event": "unsubscribe", "assets": ["yes", "no"]}), 3 * S * NS)
    assert set(p.listed) == {"new", "none", "x", "y"}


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
    p.record("c0", DATA, fill, position=("s1", 7))  # as the raw topic has it, or as text
    trades = of(rows, "trade")
    assert len({t["id"] for t in trades}) == 2  # same content, two places in the frame
    assert trades[0]["id"] == derived.trade(orjson.loads(fill)[0], 500_000, 5.0, 1000, "s1:7/0")["id"]


def test_a_gap_runs_from_the_last_thing_the_connection_received():
    rows, emit = collect()
    p = Processor(emit)
    p.record("c0", DATA, snap("a", 1 * S), 1_000_000_000)
    # It went quiet at 10 s, and capture gave up on it at 41
    dead = {"event": "closed", "reason": "4000 no PONG", "last_recv_ns": 10_000_000_000}
    p.record("c0", CONTROL, orjson.dumps(dead), 41_000_000_000)
    p.record("c0", CONTROL, orjson.dumps({"event": "connected"}), 42_000_000_000)
    p.record("c0", CONTROL, orjson.dumps({"event": "subscribed"}), 42_500_000_000)
    # A clock set back between the two doesn't make a gap that starts after it was noticed
    odd = {"event": "closed", "reason": "1006", "last_recv_ns": 60_000_000_000}
    p.record("c0", CONTROL, orjson.dumps(odd), 50_000_000_000)
    p.record("c0", CONTROL, orjson.dumps({"event": "connected"}), 51_000_000_000)
    p.record("c0", CONTROL, orjson.dumps({"event": "subscribed"}), 51_250_000_000)
    assert [(g["from_ns"], g["seconds"]) for g in of(rows, "gap")] == [
        (10_000_000_000, 32.5),
        (50_000_000_000, 1.25),
    ]


def test_a_connection_that_had_fallen_behind_leaves_a_gap_from_where_it_had_got_to():
    rows, emit = collect()
    p = Processor(emit)
    p.record("c0", DATA, snap("a", 1 * S), 1_000_000_000)
    late = message(10 * S, change("a", 11, "BUY", "0.41", "1", "0.41", "0.42"))
    p.record("c0", DATA, late, 45_000_000_000)  # it happened at 10 s and came at 45
    closed = {"event": "closed", "reason": "4000 no PONG, but other frames", "last_recv_ns": 45_500_000_000}
    p.record("c0", CONTROL, orjson.dumps(closed), 45_600_000_000)
    p.record("c0", CONTROL, orjson.dumps({"event": "subscribed"}), 48_000_000_000)
    # The next session is up to date, and its own end starts from there
    p.record("c0", DATA, message(50 * S, change("a", 12, "BUY", "0.41", "2", "0.41", "0.42")), 50_000_000_000)
    p.record("c0", CONTROL, orjson.dumps({"event": "closed", "reason": "1006"}), 51_000_000_000)
    p.record("c0", CONTROL, orjson.dumps({"event": "subscribed"}), 53_000_000_000)
    assert [(g["from_ns"], g["seconds"]) for g in of(rows, "gap")] == [
        (10_500_000_000, 37.5),
        (51_000_000_000, 2.0),
    ]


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

"""The book builder on synthetic frames shaped like the market channel's."""

from __future__ import annotations

import orjson

from pmrt.capture.frames import CONTROL, DATA
from pmrt.normalize.book import Book, to_units
from pmrt.normalize.processor import Processor

EPOCH = "3f9c2a7e-1b2c-4d5e-8f90-123456789abc"


def snapshot(asset="a", seq=10, bids=(("0.40", "100"), ("0.39", "50")), asks=(("0.42", "80"),), epoch=EPOCH):
    return {
        "event_type": "book",
        "asset_id": asset,
        "market": "m",
        "epoch": epoch,
        "seq": seq,
        "bids": [{"price": p, "size": s} for p, s in bids],
        "asks": [{"price": p, "size": s} for p, s in asks],
    }


def change(asset, seq, side, price, size, best_bid, best_ask, epoch=EPOCH):
    return {
        "asset_id": asset,
        "epoch": epoch,
        "seq": seq,
        "side": side,
        "price": price,
        "size": size,
        "best_bid": best_bid,
        "best_ask": best_ask,
    }


def frame(*changes):
    return orjson.dumps({"event_type": "price_change", "market": "m", "price_changes": list(changes)})


def test_prices_are_exact_levels_and_best_prices_follow_changes():
    assert to_units("0.5") == to_units("0.50") == 500_000
    book = Book("a")
    book.load(
        [{"price": "0.40", "size": "100"}, {"price": "0.39", "size": "50"}], [{"price": "0.42", "size": "8"}]
    )
    assert (book.best_bid, book.best_ask) == (400_000, 420_000)
    book.set_level(True, 410_000, 5.0)  # a better bid
    assert book.best_bid == 410_000
    book.set_level(True, 410_000, 0.0)  # removed: back to the next level
    assert book.best_bid == 400_000
    book.set_level(False, 420_000, 0.0)  # ask side empties
    assert book.best_ask is None
    assert book.depth(1) == {"bids": [(400_000, 100.0)], "asks": []}


def test_changes_update_books_and_match_polymarkets_best_prices():
    tob = []
    p = Processor(
        emit=lambda kind, event: tob.append(event) if kind == "tob" else None,
        check_entries=True,
        check_bba=True,
    )
    p.record(
        "c000",
        DATA,
        orjson.dumps([snapshot("a"), snapshot("b", bids=(("0.58", "10"),), asks=(("0.60", "7"),))]),
    )
    p.record(
        "c000",
        DATA,
        frame(
            change("a", 11, "BUY", "0.41", "20", "0.41", "0.42"),  # new best bid
            change("b", 11, "SELL", "0.59", "3", "0.58", "0.59"),  # new best ask (the mirror)
        ),
    )
    p.record("c000", DATA, frame(change("a", 12, "BUY", "0.41", "0", "0.4", "0.42")))  # removed
    p.record(
        "c000",
        DATA,
        orjson.dumps({"event_type": "best_bid_ask", "asset_id": "a", "best_bid": "0.40", "best_ask": "0.42"}),
    )
    s = p.summary()
    assert s["change_match_rate_synced"] == 1.0
    assert s["bba_match_rate_synced"] == 1.0
    assert s["seq"] == {"in_order": 3, "snapshot_first": 2}
    assert s["seq_missing_updates"] == 0
    assert [(e["asset_id"], e["bid"], e["ask"]) for e in tob] == [
        ("a", 410_000, 420_000),
        ("b", 580_000, 590_000),
        ("a", 400_000, 420_000),
    ]


def test_seq_gaps_repeats_and_stale_changes():
    p = Processor(check_entries=True, check_bba=True)
    p.record("c000", DATA, orjson.dumps([snapshot("a", seq=10)]))
    p.record("c000", DATA, frame(change("a", 13, "BUY", "0.38", "5", "0.40", "0.42")))  # 11, 12 missing
    p.record("c000", DATA, frame(change("a", 13, "BUY", "0.38", "5", "0.40", "0.42")))  # repeat
    p.record("c000", DATA, frame(change("a", 12, "BUY", "0.40", "0", "0.39", "0.42")))  # older: not applied
    p.record("c000", DATA, frame(change("a", 1, "BUY", "0.37", "1", "0.40", "0.42", epoch="new-epoch")))
    s = p.summary()
    assert s["seq"] == {"gap": 1, "repeat": 1, "behind": 1, "new_epoch": 1, "snapshot_first": 1}
    assert s["seq_missing_updates"] == 2
    assert p.books["a"].best_bid == 400_000  # the stale removal was skipped
    assert s["change_match_rate_synced"] == 1.0


def test_mismatches_are_counted_and_closed_sessions_mark_books_unsynced():
    p = Processor(check_entries=True, check_bba=True)
    p.record("c000", DATA, orjson.dumps([snapshot("a")]))
    p.record("c000", DATA, frame(change("a", 11, "BUY", "0.38", "5", "0.41", "0.42")))  # Polymarket says 0.41
    p.record("c000", CONTROL, orjson.dumps({"event": "closed", "reason": "1001 server shutting down"}))
    p.record("c000", DATA, frame(change("a", 12, "SELL", "0.43", "5", "0.40", "0.42")))
    p.record("c000", DATA, orjson.dumps([snapshot("a", seq=40)]))  # the new session's snapshot
    p.record("c000", DATA, frame(change("a", 41, "SELL", "0.43", "5", "0.40", "0.42")))
    s = p.summary()
    assert s["best_bid_ask_check"] == {
        "change.synced.bid_differs": 1,
        "change.unsynced.match": 1,
        "change.synced.match": 1,
        "message.synced.bid_differs": 1,
        "message.unsynced.match": 1,
        "message.synced.match": 1,
    }
    assert s["change_match_rate_synced"] == 0.5
    assert s["seq"]["snapshot_ahead"] == 1
    assert s["counts"]["control.closed"] == 1


def test_empty_sides_and_bad_input_are_counted_not_fatal():
    p = Processor(check_entries=True, check_bba=True)
    p.record("c000", DATA, orjson.dumps([snapshot("a", asks=())]))
    p.record("c000", DATA, frame(change("a", 11, "BUY", "0.40", "10", "0.40", "0")))
    p.record("c000", DATA, b"not json")
    p.record("c000", DATA, frame(change("zz", 1, "BUY", "0.4", "1", "0.4", "0.5")))
    p.record("c000", DATA, frame(change("a", 12, "HOLD", "0.40", "1", "0.40", "0")))
    s = p.summary()
    assert s["change_match_rate_synced"] == 1.0
    assert s["empty_side_forms"] == {"ask:'0'": 2}  # once per entry, once per message
    assert s["counts"]["unparsable_frames"] == 1
    assert s["counts"]["bad_changes"] == 1
    assert s["seq"]["before_snapshot"] == 1


def test_an_infinite_price_or_size_is_refused():
    """JSON can't write one, so a book holding it couldn't be read back from a checkpoint."""
    assert to_units("inf") is None and to_units("1e999") is None
    p = Processor()
    p.record("c000", DATA, orjson.dumps([snapshot("a", bids=(("0.40", "inf"), ("0.39", "50")))]))
    p.record("c000", DATA, frame(change("a", 11, "BUY", "0.41", "1e999", "0.41", "0.42")))
    p.record("c000", DATA, frame(change("a", 12, "SELL", "inf", "5", "0.41", "0.42")))
    assert p.books["a"].bids == {390_000: 50.0} and p.books["a"].asks == {420_000: 80.0}
    assert (p.counts["bad_levels"], p.counts["bad_changes"]) == (1, 2)


def test_a_best_bid_ask_frame_is_counted_without_parsing_it():
    """As the feed writes them, the type comes last (measured, run 51195738932)."""
    p = Processor()
    event = {"asset_id": "a", "best_bid": "0.41", "timestamp": "5", "event_type": "best_bid_ask"}
    p.record("c000", DATA, orjson.dumps(event))
    assert p.clock is None  # it was never read, so it didn't move the clock
    p.record("c000", DATA, orjson.dumps([event]))  # any other way of writing it is parsed as before
    assert p.clock == 5
    assert p.summary()["counts"]["events.best_bid_ask"] == 2


def test_message_level_check_uses_the_state_after_every_entry():
    p = Processor(check_entries=True, check_bba=True)
    p.record("c000", DATA, orjson.dumps([snapshot("a")]))
    # Two levels of one token in one message, both entries carrying the final best prices.
    p.record(
        "c000",
        DATA,
        frame(
            change("a", 11, "BUY", "0.41", "5", "0.41", "0.415"),
            change("a", 12, "SELL", "0.415", "5", "0.41", "0.415"),
        ),
    )
    s = p.summary()
    assert s["change_match_rate_synced"] == 0.5  # the first entry alone doesn't show the new ask yet
    assert s["message_match_rate_synced"] == 1.0


def test_best_bid_ask_is_also_checked_against_the_next_change():
    p = Processor(check_entries=True, check_bba=True)
    p.record("c000", DATA, orjson.dumps([snapshot("a")]))
    p.record(
        "c000",
        DATA,
        orjson.dumps({"event_type": "best_bid_ask", "asset_id": "a", "best_bid": "0.41", "best_ask": "0.42"}),
    )
    p.record("c000", DATA, frame(change("a", 11, "BUY", "0.41", "5", "0.41", "0.42")))
    s = p.summary()
    assert s["bba_match_rate_synced"] == 0.0  # it arrived before the change it describes
    assert s["bba_next_change_match_rate_synced"] == 1.0


def test_top_of_book_change_rates_and_active_tokens():
    p = Processor(check_entries=True, check_bba=True)
    p.record("c000", DATA, orjson.dumps([snapshot("a"), snapshot("b")]))
    msgs = [
        (0, change("a", 11, "BUY", "0.41", "5", "0.41", "0.42")),  # price
        (60_000, change("a", 12, "BUY", "0.41", "9", "0.41", "0.42")),  # size only
        (61_000, change("b", 11, "BUY", "0.30", "1", "0.40", "0.42")),  # below the top: neither
        (120_000, change("b", 12, "SELL", "0.42", "0", "0.40", "")),  # price (ask side empties)
        (180_000, change("a", 13, "BUY", "0.30", "1", "0.41", "0.42")),
    ]
    for ts, c in msgs:
        p.record(
            "c000",
            DATA,
            orjson.dumps(
                {"event_type": "price_change", "market": "m", "timestamp": str(ts), "price_changes": [c]}
            ),
        )
    s = p.summary()
    assert s["top_of_book_changes"] == {"price": 2, "size_only": 1}
    assert s["top_of_book_changes_per_second"] == {"price": round(2 / 180, 1), "size_only": round(1 / 180, 1)}
    assert s["tokens_changed_per_minute"] == {"minutes": 2, "mean": 1.5, "max": 2}


def test_a_whole_book_at_the_same_number_is_compared_on_every_level():
    p = Processor()

    def send(*events):
        p.record("c000", DATA, orjson.dumps(list(events)))

    send(snapshot("a"))
    p.record("c000", DATA, frame(change("a", 11, "BUY", "0.38", "7.25", "0.40", "0.42")))
    rebuilt = {"seq": 11, "asks": (("0.42", "80"),)}
    bids = (("0.40", "100"), ("0.39", "50"), ("0.38", "7.25"))
    send(snapshot("a", **rebuilt, bids=bids))
    assert dict(p.levels) == {
        "same": 1,
        "sizes differ": 0,
        "levels missing": 0,
        "levels too many": 0,
        "other levels": 0,
    }
    # Each one replaces the book, so the next is compared with it
    send(snapshot("a", **rebuilt, bids=(*bids[:2], ("0.38", "7"))))
    send(snapshot("a", **rebuilt, bids=(*bids[:2], ("0.38", "7"), ("0.01", "1"))))  # one we didn't have
    send(snapshot("a", **rebuilt, bids=bids[:2]))  # two we shouldn't have
    send(snapshot("a", seq=11, asks=(("0.43", "80"),), bids=bids[:2]))
    assert [*p.levels.values()] == [1, 1, 1, 1, 1]
    # A later number, or another epoch, says nothing about the book we had
    send(snapshot("a", seq=12), snapshot("a", seq=12, epoch="another"), snapshot("b"))
    assert sum(p.levels.values()) == 5
    assert p.summary()["every_level_check"] == dict(p.levels)


def test_a_book_that_comes_again_says_whether_a_change_had_been_missed():
    """Every copy says when the book last changed. The connection was cut at 100 s."""
    p = Processor()

    def book(asset, seq, changed_s, epoch="e1"):
        return snapshot(asset, seq=seq, epoch=epoch) | {"timestamp": str(changed_s * 1000)}

    def control(at_s, event, **fields):
        p.record("c000", CONTROL, orjson.dumps({"event": event, **fields}), at_s * 10**9)

    first = [
        book(asset, 10, 20) for asset in ("quiet", "changed-meanwhile", "stopped", "just-before", "anew")
    ]
    p.record("c000", DATA, orjson.dumps(first), 30 * 10**9)
    control(130, "closed", reason="4000 no PONG", last_recv_ns=100 * 10**9)
    control(131, "connected")
    control(131, "subscribed", assets=[b["asset_id"] for b in first])
    again = [
        book("quiet", 10, 20),
        book("changed-meanwhile", 17, 120),
        book("stopped", 11, 60),  # that change was sent while the connection was up, and never came
        book("just-before", 11, 98),  # this one may have been on its way
        book("anew", 3, 60, epoch="e2"),  # numbers of another epoch don't compare
    ]
    p.record("c000", DATA, orjson.dumps(again), 132 * 10**9)
    assert dict(p.until_gaps) == {"nothing missed": 3, "a change missed": 1}
    # Whole books that come after trades aren't from after a gap
    p.record("c000", DATA, orjson.dumps([book("quiet", 12, 60)]), 140 * 10**9)
    assert p.summary()["books_until_gaps"] == {"nothing missed": 3, "a change missed": 1}

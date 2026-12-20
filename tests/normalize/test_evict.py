"""Books of tokens capture no longer subscribes are dropped, after their open rows."""

from __future__ import annotations

import orjson
import pytest

from pmrt.capture.frames import CONTROL, DATA
from pmrt.normalize import checkpoint, derived
from pmrt.normalize.processor import Processor

from .test_books import change
from .test_derived import message, snap

S = 1_000
Q = derived.QUARTER_MS


def ctl(conn, ms, event, **fields):
    """A capture control record, received at ``ms``."""
    return (conn, CONTROL, orjson.dumps({"event": event, **fields}), ms * 1_000_000)


def data(conn, ms, payload):
    return (conn, DATA, payload, ms * 1_000_000)


def price(asset, seq, side, px, size, bid, ask, ms, conn="c0"):
    """A price change sent and received at ``ms``."""
    return data(conn, ms, message(ms, change(asset, seq, side, px, size, bid, ask)))


def records(unsubscribe=True):
    """Two tokens on one connection. "a" is unsubscribed (its market closed) before a
    quarter-hour boundary; "b" carries on past two of them."""
    recs = [
        ctl("c0", Q - 120 * S, "connected", tokens=2),
        ctl("c0", Q - 119 * S, "subscribed", tokens=2, assets=["a", "b"]),
        data("c0", Q - 118 * S, snap("a", Q - 118 * S)),
        data("c0", Q - 118 * S, snap("b", Q - 118 * S)),
        price("a", 11, "BUY", "0.41", "7", "0.41", "0.42", Q - 90 * S),
    ]
    if unsubscribe:
        recs.append(ctl("c0", Q - 60 * S, "unsubscribe", tokens=1, total=1, assets=["a"]))
    return [
        *recs,
        price("b", 11, "SELL", "0.42", "5", "0.4", "0.42", Q + 30 * S),
        price("b", 12, "BUY", "0.40", "9", "0.4", "0.42", 2 * Q + 30 * S),
    ]


def run(recs, proc=None, start=0):
    rows: list = []
    proc = proc or Processor(lambda kind, row: rows.append((kind, row)))
    for n, (conn, kind, payload, recv_ns) in enumerate(recs, start=start):
        proc.record(conn, kind, payload, recv_ns, f"s:{n}")
    return proc, rows


def of(rows, asset):
    return [(kind, row) for kind, row in rows if row.get("asset_id") == asset]


def test_an_unsubscribed_token_writes_its_open_rows_then_its_book_is_dropped():
    kept, kept_rows = run(records(unsubscribe=False))
    kept.finish()
    dropped, dropped_rows = run(records())
    dropped.finish()

    assert "a" not in dropped.books and "a" not in dropped.tracks and "a" not in dropped.asset_conn
    assert dropped.counts["books_evicted"] == 1
    assert of(dropped_rows, "b") == of(kept_rows, "b")  # untouched
    # "a" keeps every row up to the unsubscribe, the same rows...
    assert of(dropped_rows, "a") == [(k, r) for k, r in of(kept_rows, "a") if k != "book_15m"]
    assert [k for k, _ in of(dropped_rows, "a")] == ["tob", "depth_1m"]
    # ... and loses only its unchanging book, written again at each boundary after it
    assert [r["at"] for k, r in of(kept_rows, "a") if k == "book_15m"] == [Q, 2 * Q]


def test_an_unsubscribe_from_another_connection_keeps_the_book():
    recs = [*records(unsubscribe=False)[:5], ctl("c1", Q - 60 * S, "unsubscribe", tokens=1, assets=["a"])]
    proc, _ = run(recs)
    assert "a" in proc.books
    assert proc.counts["books_evicted"] == 0


def test_changes_the_server_sent_before_the_unsubscribe_are_counted_apart():
    recs = [*records()[:6], price("a", 12, "BUY", "0.41", "8", "0.41", "0.42", Q - 59 * S)]
    proc, rows = run(recs)
    assert proc.seq["after_unsubscribe"] == 1
    assert proc.seq["before_snapshot"] == 0
    assert "a" not in proc.books
    assert of(rows, "a") == of(run(records()[:6])[1], "a")  # no row from it


def test_a_resubscribed_token_starts_again_from_its_snapshot():
    recs = [*records()[:6], data("c0", Q - 30 * S, snap("a", Q - 30 * S, seq=20))]
    proc, _ = run(recs)
    assert proc.books["a"].seq == 20
    assert "a" not in proc.evicted


def test_the_subscribed_set_after_a_reconnect_drops_tokens_the_connection_lost():
    recs = [
        *records(unsubscribe=False)[:5],
        ctl("c0", Q - 80 * S, "closed", reason="1001"),
        ctl("c0", Q - 79 * S, "connected", tokens=1),
        # "a" was removed while the connection was down, so the new set leaves it out
        ctl("c0", Q - 78 * S, "subscribed", tokens=1, assets=["b"]),
    ]
    proc, rows = run(recs)
    assert set(proc.books) == {"b"}
    assert proc.counts["books_evicted"] == 1
    assert [kind for kind, _ in rows].count("gap") == 1  # the reconnect is still a gap


def test_a_token_another_connection_feeds_now_is_kept():
    recs = [
        *records(unsubscribe=False)[:5],
        # after a capture restart "a" is on c1, and c1's snapshot arrived first
        ctl("c1", Q - 80 * S, "connected", tokens=1),
        ctl("c1", Q - 80 * S, "subscribed", tokens=1, assets=["a"]),
        data("c1", Q - 79 * S, snap("a", Q - 79 * S, seq=30)),
        ctl("c0", Q - 78 * S, "subscribed", tokens=1, assets=["b"]),
    ]
    proc, _ = run(recs)
    assert set(proc.books) == {"a", "b"}
    assert proc.asset_conn["a"] == "c1"
    assert proc.counts["books_evicted"] == 0


def test_older_records_with_counts_only_drop_nothing():
    recs = [
        *records(unsubscribe=False)[:5],
        ctl("c0", Q - 60 * S, "unsubscribe", tokens=1, total=1),
        ctl("c0", Q - 59 * S, "subscribed", tokens=1),
    ]
    proc, _ = run(recs)
    assert set(proc.books) == {"a", "b"}


@pytest.mark.parametrize("cut", range(1, len(records())))
def test_a_restored_processor_drops_the_same_books_as_an_unbroken_one(cut):
    whole, full = run(records())
    whole.finish()

    first, before = run(records()[:cut])  # stops without warning: no finish()
    saved = orjson.loads(checkpoint.encode("pm.raw.v1", 0, first.state()))["state"]
    after: list = []
    second = Processor(lambda kind, row: after.append((kind, row)))
    second.restore(saved)
    run(records()[cut:], second, start=cut)
    second.finish()

    assert before + after == full
    assert set(second.books) == set(whole.books) == {"b"}

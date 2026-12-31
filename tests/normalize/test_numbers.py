"""Capture numbers its records within each session, so one that never got here shows as a number that was
skipped (ADR 0041). Its connection's books may have missed something, and count as out of date."""

from __future__ import annotations

import orjson

from pmrt.capture.frames import Record, Session
from pmrt.capture.listing import LISTING
from pmrt.normalize.processor import Processor

from .test_books import change
from .test_derived import S, collect, message, of, snap

LOST = "records lost before the broker"


class Capture:
    """One connection's sessions, each record handed on unless it's lost on the way."""

    def __init__(self, p: Processor, conn: str = "c0") -> None:
        self.p, self.conn, self.now_s = p, conn, 0.0
        self.open()

    def open(self) -> None:
        self.session = Session(self.conn, clock_ns=lambda: int(self.now_s * 1e9))

    def _hand_on(self, record: Record, lost: bool) -> None:
        if not lost:
            self.p.record(
                record.conn, record.kind, record.payload, record.recv_ns, (record.session, record.seq)
            )

    def control(self, at_s: float, event: str, lost: bool = False, **fields) -> None:
        self.now_s = at_s
        self._hand_on(self.session.control(event, **fields), lost)

    def data(self, at_s: float, payload: bytes, lost: bool = False) -> None:
        self.now_s = at_s
        self._hand_on(self.session.data(payload), lost)

    def opens(self, at_s: float, lost: bool = False) -> None:
        self.open()
        self.control(at_s, "connected", lost)
        self.control(at_s, "subscribed", lost, assets=["a", "b"])

    def bid(self, at_s: float, seq: int, lost: bool = False) -> None:
        self.data(
            at_s, message(int(at_s * S), change("a", seq, "BUY", "0.41", str(seq), "0.41", "0.42")), lost
        )


def started() -> tuple[list, Processor, Capture]:
    rows, emit = collect()
    p = Processor(emit)
    c = Capture(p)
    c.opens(1)
    c.data(2, snap("a", 2 * S))
    c.data(2, snap("b", 2 * S))
    c.bid(3, 11)
    assert p.records_missing == 0 and not p.unsynced and not of(rows, "gap")
    return rows, p, c


def gaps(rows: list) -> list[tuple]:
    """The times that the connection counts as cut."""
    cut = [g for g in of(rows, "gap") if g["kind"] == "session"]
    return [(g["conn"], g["from_ns"] / 1e9, g["to_ns"] / 1e9, g["reason"]) for g in cut]


def test_a_session_whose_opening_never_arrived_is_a_gap_and_its_books_are_out_of_date():
    """What happened on the server on December 31: the new session's first messages were lost after a
    restart. The rest of it went onto the books from before, and nothing said so."""
    rows, p, c = started()
    c.opens(300, lost=True)
    c.data(300, snap("a", 300 * S, seq=500), lost=True)
    c.data(301, snap("b", 301 * S, seq=700))  # this one's back in time
    c.bid(302, 501)
    assert gaps(rows) == [("c0", 3, 301, LOST)]
    assert p.records_missing == 3 and p.missed_ns == 301 * 10**9
    assert p.unsynced == {"a"}
    c.data(400, snap("a", 400 * S, seq=502))
    assert not p.unsynced and len(gaps(rows)) == 1


def test_so_are_numbers_that_are_missing_in_the_middle_of_a_session():
    rows, p, c = started()
    c.bid(4, 12, lost=True)
    c.bid(5, 13, lost=True)
    c.bid(6, 14)
    assert gaps(rows) == [("c0", 3, 6, LOST)]
    assert p.records_missing == 2 and p.unsynced == {"a", "b"}


def test_the_hour_after_a_hole_says_that_the_book_wasnt_live():
    rows, _, c = started()
    c.bid(3_000, 12, lost=True)
    c.bid(3_100, 13)
    c.bid(3_700, 14)  # the first change after the hour writes its row
    [row] = [r for r in of(rows, "liquidity_1h") if r["asset_id"] == "a"]
    assert row["at"] == 3_600 * S and not row["synced"]


def test_a_gap_is_recorded_once_whatever_part_of_the_reconnect_is_lost():
    rows, p, c = started()
    c.control(10, "closed", reason="1006", last_recv_ns=9 * 10**9)
    c.opens(12, lost=True)
    c.bid(13, 20)  # the close arrived, the opening didn't: from the close on, for its reason
    assert gaps(rows) == [("c0", 9, 13, "1006")]
    c.open()
    c.control(50, "connected", lost=True)
    c.control(50, "subscribed", assets=["a", "b"])
    assert gaps(rows)[1:] == [("c0", 13, 50, LOST)]
    assert p.records_missing == 3


def test_missing_names_and_results_are_counted_and_no_gap_in_a_book():
    rows, p, _ = started()
    listing = Capture(p, LISTING)
    listing.control(5, "markets", markets=[])
    listing.control(6, "results", lost=True, markets=[])
    listing.control(7, "markets", markets=[])
    assert p.records_missing == 1 and not of(rows, "gap") and not p.unsynced


def test_a_reader_that_begins_in_the_middle_or_sees_a_record_twice_misses_nothing():
    rows, emit = collect()
    p = Processor(emit)
    c = Capture(p)
    c.opens(1, lost=True)  # older than what the topic still has
    c.data(2, snap("a", 2 * S))
    c.bid(3, 11)
    p.record("c0", "data", message(3 * S), 3 * 10**9, (c.session.id, c.session.last_seq))
    c.bid(4, 12)
    assert p.records_missing == 0 and not of(rows, "gap")


def test_the_numbers_go_on_after_a_restart_of_the_normalizer():
    _, p, c = started()
    saved = orjson.loads(orjson.dumps(p.state(), option=orjson.OPT_NON_STR_KEYS))
    rows, emit = collect()
    c.p = Processor(emit)
    c.p.restore(saved)
    c.bid(4, 12)
    assert c.p.records_missing == 0
    c.bid(5, 13, lost=True)
    c.bid(6, 14)
    assert c.p.records_missing == 1 and gaps(rows) == [("c0", 4, 6, LOST)]

    del saved["numbers"]  # a state from before they were counted
    c.p = Processor()
    c.p.restore(saved)
    c.bid(7, 15)
    assert c.p.records_missing == 0
